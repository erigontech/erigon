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

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// TestGetLogsFromPersistedReceipts serves eth_getLogs from the persistent receipt cache, where
// a receipt read for the wrong txNum would still carry the requested transaction's hash.
func TestGetLogsFromPersistedReceipts(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = false // assertions re-execute instead of serving the persistent cache

	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
		execmoduletester.WithEnableDomain(kv.RCacheDomain),
	)
	signer := types.LatestSignerForChainID(nil)
	topics := []common.Hash{{0x11}, {0x22}, {0x33}}
	c, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
		for _, topic := range topics {
			logOnCreate := append(append([]byte{0x7f}, topic[:]...), 0x60, 0x00, 0x60, 0x00, 0xa1, 0x00) // PUSH32 topic PUSH1 0 PUSH1 0 LOG1 STOP
			txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	logs, err := logsOf(api.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}))
	require.NoError(t, err)
	require.Len(t, logs, len(topics))
	for i, l := range logs {
		require.Equal(t, c.Blocks[0].Transactions()[i].Hash(), l.TxHash)
		require.Equal(t, []common.Hash{topics[i]}, l.Topics)
	}
}

// eth_getTransactionReceipt and eth_getLogs return the position in the block as eth_getBlockReceipts does, for a
// cached receipt whose index is its txNum (served from the cache) or any other wrong index (computed again).
func TestPersistedReceiptWithTxNumAsIndex(t *testing.T) {
	enableHistoricalRCache(t)
	for _, tc := range []struct {
		name   string
		index  func(txNum uint64) uint
		served bool // from the persistent cache.
	}{
		{"txNum as index", func(txNum uint64) uint { return uint(txNum) }, true},
		{"another index", func(uint64) uint { return 3_246_875_000 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newLatestLogsTestChain(t)
			base := newBaseApiForTest(m)
			var header *types.Header
			var minTxNum uint64
			require.NoError(t, m.DB.ViewTemporal(m.Ctx, func(tx kv.TemporalTx) (err error) {
				if header, err = base._blockReader.HeaderByNumber(m.Ctx, tx, 1); err != nil {
					return err
				}
				minTxNum, err = base._txNumReader.Min(m.Ctx, tx, 1)
				return err
			}))
			// Give transaction 1's stored receipt a wrong index.
			entries := map[string][]byte{}
			require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
				if err := tx.ForEach(kv.TblRCacheHistoryVals, nil, func(k, v []byte) error {
					r := &types.ReceiptForStorage{}
					if len(v) == 0 || rlp.DecodeBytes(v, r) != nil || r.TransactionIndex != 1 {
						return nil
					}
					r.TransactionIndex = tc.index(minTxNum + 2)
					var buf bytes.Buffer
					if err := r.EncodeRLP(&buf); err != nil {
						return err
					}
					entries[string(k)] = buf.Bytes()
					return nil
				}); err != nil {
					return err
				}
				for k, v := range entries {
					if err := tx.Put(kv.TblRCacheHistoryVals, []byte(k), v); err != nil {
						return err
					}
				}
				return nil
			}))
			require.Len(t, entries, 1)

			tx, err := m.DB.BeginTemporalRo(m.Ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			for i := range 3 {
				r, ok, err := base.receiptsGenerator.PersistedReceipt(m.Ctx, tx, header, i, minTxNum+1+uint64(i), common.Hash{}, base.receiptsGenerator.ReceiptCacheable(m.Ctx, tx, header))
				require.NoError(t, err)
				require.Equal(t, i != 1 || tc.served, ok, "transaction %d", i)
				if ok {
					require.Equal(t, uint(i), r.TransactionIndex, "transaction %d", i)
				}
			}

			// Fresh APIs: a receipt in the in-memory caches would hide the persisted one.
			logs, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}))
			require.NoError(t, err)
			require.Len(t, logs, 3)
			for i, l := range logs {
				require.Equal(t, hexutil.Uint(i), l.TxIndex)
			}
			receipt, err := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetTransactionReceipt(m.Ctx, logs[1].TxHash)
			require.NoError(t, err)
			require.Equal(t, hexutil.Uint64(1), receipt.TransactionIndex)
			require.Equal(t, hexutil.Uint(1), receipt.Logs[0].TxIndex)
		})
	}
}

// TestGetReceiptAssertsBeforeStamping re-executes a persisted receipt with logs under ERIGON_ASSERT,
// which compares it with the persisted one before the cache stamps its logs with the block time.
func TestGetReceiptAssertsBeforeStamping(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true

	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
		execmoduletester.WithEnableDomain(kv.RCacheDomain),
	)
	signer := types.LatestSignerForChainID(nil)
	logOnCreate := []byte{0x60, 0x00, 0x60, 0x00, 0xa0, 0x00} // PUSH1 0 PUSH1 0 LOG0 STOP
	c, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	var receipt *ethutils.RPCReceipt
	require.NotPanics(t, func() {
		receipt, err = api.GetTransactionReceipt(m.Ctx, c.Blocks[0].Transactions()[0].Hash())
	})
	require.NoError(t, err)
	require.Len(t, receipt.Logs, 1)
}

func TestGetLogs(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	{
		ethApi := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

		logs, err := logsOf(ethApi.GetLogs(context.Background(), filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(10)}))
		require.NoError(err)
		assert.Equal(hexutil.Uint64(10), logs[0].BlockNumber)

		// filter by wrong address
		logs, err = logsOf(ethApi.GetLogs(context.Background(), filters.FilterCriteria{
			FromBlock: big.NewInt(10),
			ToBlock:   big.NewInt(10),
			Addresses: common.Addresses{common.Address{}},
		}))
		require.NoError(err)
		assert.Empty(logs)

		// filter by wrong address
		logs, err = logsOf(ethApi.GetLogs(m.Ctx, filters.FilterCriteria{
			FromBlock: big.NewInt(10),
			ToBlock:   big.NewInt(10),
			Topics:    [][]common.Hash{{common.HexToHash("0x68f6a0f063c25c6678c443b9a484086f15ba8f91f60218695d32a5251f2050eb")}},
		}))
		require.NoError(err)
		assert.Len(logs, 1)
	}
}

func TestErigonGetLatestLogsWithCountStaysInsideTheRangeLimit(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	const rangeLimit = 1
	api := NewErigonAPI(newBaseApiWithLimits(m, rangeLimit, 0, 0), m.DB, nil)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	latest, err := rpchelper.GetLatestBlockNumber(tx)
	require.NoError(t, err)

	logs, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{}, filters.LogFilterOptions{LogCount: 1_000_000})
	require.NoError(t, err)
	for _, l := range logs {
		require.GreaterOrEqual(t, uint64(l.BlockNumber), latest-rangeLimit)
	}
}

func TestErigonGetLatestLogs(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	assert := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	db := m.DB
	api := NewErigonAPI(newBaseApiForTest(m), db, nil)
	expectedLogs, _ := api.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())})

	expectedRPCLogs := make(types.Logs, 0, len(expectedLogs))
	for _, expectedLog := range slices.Backward(expectedLogs) {
		expectedRPCLogs = append(expectedRPCLogs, expectedLog)
	}
	actual, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())}, filters.LogFilterOptions{
		LogCount: uint64(len(expectedLogs)),
	})
	if err != nil {
		t.Errorf("calling erigon_getLatestLogs: %v", err)
	}
	require.NotNil(t, actual)
	assert.Equal(expectedRPCLogs, actual)

	stampedAt := hexutil.Uint64(100)
	expectedLog := &types.Log{
		Address:        common.HexToAddress("0x3CB5b6E26e0f37F2514D45641F15Bd6fEC2E0c4c"),
		Topics:         []common.Hash{common.HexToHash("0x68f6a0f063c25c6678c443b9a484086f15ba8f91f60218695d32a5251f2050eb")},
		Data:           []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 151, 160, 176, 241, 203, 220, 75, 75, 222, 127, 170, 33, 171, 34, 107, 143, 20, 185, 234, 201},
		BlockNumber:    10,
		TxHash:         common.HexToHash("0xb6449d8e167a8826d050afe4c9f07095236ff769a985f02649b1023c2ded2059"),
		TxIndex:        0,
		BlockHash:      common.HexToHash("0x6804117de2f3e6ee32953e78ced1db7b20214e0d8c745a03b8fecf7cc8ee76ef"),
		Index:          0,
		Removed:        false,
		BlockTimestamp: &stampedAt,
	}
	assert.Equal(expectedLog, actual[0])
}

func TestGetLatestLogsFrameFeeAccounting(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	sender, target := common.HexToAddress("0x1000"), common.HexToAddress("0x2000")
	const initialBalance = 1_000_000_000_000_000_000
	topic := common.HexToHash("0x42")

	// Skipping the fee debit leaves the payer's full balance and takes the revert branch.
	code := program.New().Push(sender).Op(vm.BALANCE).Push(initialBalance).Op(vm.EQ)
	revertJump := code.Size()
	code.Push(0).Op(vm.JUMPI).Push(topic).Push0().Push0().Op(vm.LOG1, vm.STOP)
	_, revertPC := code.Jumpdest()
	require.Less(t, revertPC, uint64(256))
	code.Bytes()[revertJump+1] = byte(revertPC)
	code.Push0().Push0().Op(vm.REVERT)

	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: cfg, GasLimit: 30_000_000, BaseFee: uint256.NewInt(1),
		Alloc: types.GenesisAlloc{
			sender: {
				Balance: big.NewInt(initialBalance),
				Code:    program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(),
			},
			target: {Code: code.Bytes()},
		},
	}))
	frameTx := &types.FrameTransaction{
		ChainID: *cfg.ChainID, SenderAddress: sender,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
			{Mode: types.FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 10_000}},
		},
	}
	frameTx.Fees.MaxFee.SetUint64(2 * frameTx.GetGasLimit())
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) { b.AddTx(frameTx) })
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	require.Len(t, pack.Receipts[0][0].Logs, 1)

	block := pack.Blocks[0]
	want := types.StampedLog(pack.Receipts[0][0].Logs[0], block.Time())
	want.BlockHash = block.Hash()
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	logs, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{BlockHash: &want.BlockHash}, filters.LogFilterOptions{LogCount: 1})
	require.NoError(t, err)
	require.Equal(t, types.Logs{want}, logs)
}

func TestGetLatestLogsStopsBeforePrunedBlocks(t *testing.T) {
	t.Parallel()
	m, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	require.NoError(t, m.InsertChain(chain))
	const firstRetained = uint64(10)
	dropBodies(t, m.DB, 1, firstRetained)
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		// Keep the preceding block's max txNum to resolve the retained block's start.
		for block := uint64(1); block < firstRetained-1; block++ {
			if err := tx.Delete(kv.MaxTxNum, hexutil.EncodeTs(block)); err != nil {
				return err
			}
		}
		return nil
	}))
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	want, err := api.GetLogs(m.Ctx, blockFilter(firstRetained))
	require.NoError(t, err)
	require.Len(t, want, 1)

	for _, tc := range []struct {
		name       string
		options    filters.LogFilterOptions
		unfiltered bool
		noMatch    bool
		pruned     bool
	}{
		{name: "log_count", options: filters.LogFilterOptions{LogCount: 1}},
		{name: "block_count", options: filters.LogFilterOptions{BlockCount: 1}},
		{name: "too_few_logs", options: filters.LogFilterOptions{LogCount: 2}, pruned: true},
		{name: "too_few_blocks", options: filters.LogFilterOptions{BlockCount: 2}, pruned: true},
		{name: "no_matches", options: filters.LogFilterOptions{LogCount: 1}, noMatch: true, pruned: true},
		{name: "unfiltered_log_count", options: filters.LogFilterOptions{LogCount: 1}, unfiltered: true},
		{name: "unfiltered_block_count", options: filters.LogFilterOptions{BlockCount: 1}, unfiltered: true},
		{name: "unfiltered_too_few_logs", options: filters.LogFilterOptions{LogCount: 2}, unfiltered: true, pruned: true},
		{name: "unfiltered_too_few_blocks", options: filters.LogFilterOptions{BlockCount: 2}, unfiltered: true, pruned: true},
	} {
		for _, from := range []uint64{0, 5} {
			t.Run(fmt.Sprintf("%s/from_%d", tc.name, from), func(t *testing.T) {
				criteria := filters.FilterCriteria{
					FromBlock: new(big.Int).SetUint64(from),
					ToBlock:   new(big.Int).SetUint64(firstRetained),
				}
				if !tc.unfiltered {
					topic := want[0].Topics[0]
					if tc.noMatch {
						topic = common.Hash{}
					}
					criteria.Topics = [][]common.Hash{{topic}}
				}
				logs, err := api.GetLatestLogs(m.Ctx, criteria, tc.options)
				if tc.pruned {
					require.ErrorIs(t, err, state.ErrPruned)
					require.Nil(t, logs)
					return
				}
				require.NoError(t, err)
				require.Equal(t, want, logs)
			})
		}
	}
	t.Run("range_below_block_floor", func(t *testing.T) {
		for _, from := range []uint64{0, 5} {
			for _, filtered := range []bool{false, true} {
				t.Run(fmt.Sprintf("from_%d/filtered_%t", from, filtered), func(t *testing.T) {
					criteria := filters.FilterCriteria{
						FromBlock: new(big.Int).SetUint64(from),
						ToBlock:   big.NewInt(5),
					}
					if filtered {
						criteria.Topics = [][]common.Hash{{want[0].Topics[0]}}
					}
					logs, err := api.GetLatestLogs(m.Ctx, criteria, filters.LogFilterOptions{LogCount: 1})
					require.ErrorIs(t, err, state.ErrPruned)
					require.Nil(t, logs)
				})
			}
		}
	})
	t.Run("unavailable_transactions", func(t *testing.T) {
		base := newBaseApiForTest(m)
		base._blockReader = &fixedMinimumBlockReader{FullBlockReader: base._blockReader, floor: firstRetained + 1}
		api := NewErigonAPI(base, m.DB, nil)
		logs, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{
			ToBlock: new(big.Int).SetUint64(firstRetained),
		}, filters.LogFilterOptions{BlockCount: 1})
		require.ErrorIs(t, err, state.ErrPruned)
		require.Nil(t, logs)
	})
}

func TestGetLatestLogsAtHistoryBoundary(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	topics := []common.Hash{{0x11}, {0x22}, {0x33}}
	signer := types.LatestSignerForChainID(nil)
	m := mockWithGenerator(t, 2, func(i int, block *blockgen.BlockGen) {
		if i != 0 {
			return
		}
		for _, topic := range topics {
			logOnCreate := append(append([]byte{0x7f}, topic[:]...), 0x60, 0x00, 0x60, 0x00, 0xa1, 0x00) // PUSH32 topic PUSH1 0 PUSH1 0 LOG1 STOP
			txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	want, err := api.GetLatestLogs(ctx, blockFilter(1), filters.LogFilterOptions{LogCount: 3})
	require.NoError(t, err)
	require.Len(t, want, 3)
	require.Equal(t, hexutil.Uint(2), want[0].TxIndex)
	require.Equal(t, hexutil.Uint(1), want[1].TxIndex)

	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	start, err := api._txNumReader.Min(ctx, tx, 1)
	require.NoError(t, err)
	// Report history from the second user transaction, leaving the reader's data
	// intact so a missing gate would serve the pruned first transaction too.
	api.db = historyFloorDB{TemporalRoDB: m.DB, startTxNum: start + 2}

	t.Run("retained_logs", func(t *testing.T) {
		logs, err := api.GetLatestLogs(ctx, blockFilter(1), filters.LogFilterOptions{LogCount: 2})
		require.NoError(t, err)
		require.Equal(t, want[:2], logs)
	})
	t.Run("retained_topic", func(t *testing.T) {
		criteria := blockFilter(1)
		criteria.Topics = [][]common.Hash{{topics[2]}}
		logs, err := api.GetLatestLogs(ctx, criteria, filters.LogFilterOptions{LogCount: 1})
		require.NoError(t, err)
		require.Equal(t, want[:1], logs)
	})
	t.Run("pruned_transaction", func(t *testing.T) {
		logs, err := api.GetLatestLogs(ctx, blockFilter(1), filters.LogFilterOptions{LogCount: 3})
		require.ErrorIs(t, err, state.ErrPruned)
		require.Nil(t, logs)
	})
	t.Run("exhausted_topic_index", func(t *testing.T) {
		criteria := blockFilter(1)
		criteria.Topics = [][]common.Hash{{topics[2]}}
		logs, err := api.GetLatestLogs(ctx, criteria, filters.LogFilterOptions{LogCount: 2})
		require.ErrorIs(t, err, state.ErrPruned)
		require.Nil(t, logs)
	})
	t.Run("incomplete_block", func(t *testing.T) {
		criteria := blockFilter(1)
		criteria.Topics = [][]common.Hash{{topics[2]}}
		logs, err := api.GetLatestLogs(ctx, criteria, filters.LogFilterOptions{BlockCount: 1})
		require.ErrorIs(t, err, state.ErrPruned)
		require.Nil(t, logs)
	})
}

func TestErigonGetLatestLogsIgnoreTopics(t *testing.T) {
	assert := assert.New(t)
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	db := m.DB
	api := NewErigonAPI(newBaseApiForTest(m), db, nil)
	expectedLogs, _ := api.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())})

	expectedRPCLogs := make(types.Logs, 0, len(expectedLogs))
	for _, expectedLog := range slices.Backward(expectedLogs) {
		expectedRPCLogs = append(expectedRPCLogs, expectedLog)
	}

	var lastBlock uint64
	var blockCount uint64
	containsTopics := make([][]common.Hash, 0)

	for i := range expectedLogs {
		if uint64(expectedLogs[i].BlockNumber) != lastBlock {
			blockCount++
		}
		containsTopics = append(containsTopics, []common.Hash{
			expectedLogs[i].Topics[0],
		})
	}
	actual, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{Topics: containsTopics}, filters.LogFilterOptions{
		BlockCount: blockCount,
	})
	if err != nil {
		t.Errorf("calling erigon_getLatestLogs: %v", err)
	}
	require.NotNil(t, actual)
	assert.EqualValues(expectedRPCLogs, actual)
}

func TestErigonGetLatestLogsIgnoreTopicsOrderMatchesAnyGroup(t *testing.T) {
	m := newLatestLogsTestChain(t)
	crit := blockFilter(1)
	want, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.Len(t, want, 3)

	crit.Topics = [][]common.Hash{{{0x11}}, {{0x22}}}
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	got, err := api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 3, IgnoreTopicsOrder: true})
	require.NoError(t, err)
	require.Equal(t, types.Logs{want[1], want[0]}, got)
}

func TestErigonGetLatestLogsCountsOnlyMatchingLogs(t *testing.T) {
	signer := types.LatestSignerForChainID(nil)
	m := mockWithGenerator(t, 1, func(i int, block *blockgen.BlockGen) {
		var code []byte
		for _, topic := range []common.Hash{{0x22}, {0x11}, {0x22}} {
			code = append(append(append(code, 0x7f), topic[:]...), 0x60, 0x00, 0x60, 0x00, 0xa1) // PUSH32 topic PUSH1 0 PUSH1 0 LOG1
		}
		for range 2 {
			txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), code), *signer, testKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	crit := blockFilter(1)
	all, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.Len(t, all, 6)

	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	got, err := api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 1})
	require.NoError(t, err)
	require.Equal(t, all[5:], got)
	got, err = api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 4})
	require.NoError(t, err)
	require.Equal(t, types.Logs{all[3], all[4], all[5], all[2]}, got)

	crit.Topics = [][]common.Hash{{{0x11}}}
	for _, ignoreOrder := range []bool{false, true} {
		got, err := api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 1, IgnoreTopicsOrder: ignoreOrder})
		require.NoError(t, err)
		require.Equal(t, all[4:5], got, "IgnoreTopicsOrder=%v", ignoreOrder)
	}
}

// The log index matches topics per transaction: separate A and B logs match an [[A],[B]] query, but no log passes the filter.
func TestErigonGetLatestLogsBlockCountSkipsBlocksWithoutMatchingLogs(t *testing.T) {
	a, b := common.Hash{0x11}, common.Hash{0x22}
	signer := types.LatestSignerForChainID(nil)
	m := mockWithGenerator(t, 2, func(i int, block *blockgen.BlockGen) {
		code := slices.Concat([]byte{0x7f}, b[:], []byte{0x7f}, a[:], []byte{0x60, 0x00, 0x60, 0x00, 0xa2}) // LOG2 A B
		if i == 1 {
			code = slices.Concat([]byte{0x7f}, a[:], []byte{0x60, 0x00, 0x60, 0x00, 0xa1, 0x7f}, b[:], []byte{0x60, 0x00, 0x60, 0x00, 0xa1}) // LOG1 A, LOG1 B
		}
		txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), code), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(2), Topics: [][]common.Hash{{a}, {b}}}
	want, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.Len(t, want, 1)
	require.EqualValues(t, 1, want[0].BlockNumber)

	got, err := NewErigonAPI(newBaseApiForTest(m), m.DB, nil).GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{BlockCount: 1})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

var (
	// testKey is a private key to use for funding a tester account.
	testKey, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")

	// testAddr is the Ethereum address of the tester account.
	testAddr = crypto.PubkeyToAddress(testKey.PublicKey)
)

func TestGetBlockReceiptsByBlockHash(t *testing.T) {
	// Define three accounts to simulate transactions with
	acc1Key, _ := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	acc2Key, _ := crypto.HexToECDSA("49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee")
	acc1Addr := crypto.PubkeyToAddress(acc1Key.PublicKey)
	acc2Addr := crypto.PubkeyToAddress(acc2Key.PublicKey)

	signer := types.LatestSignerForChainID(nil)
	// Create a chain generator with some simple transactions (blatantly stolen from @fjl/chain_markets_test)
	generator := func(i int, block *blockgen.BlockGen) {
		switch i {
		case 0:
			// In block 1, the test bank sends account #1 some ether.
			tx, _ := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), acc1Addr, uint256.NewInt(10000), params.TxGas, nil, nil), *signer, testKey)
			block.AddTx(tx)
		case 1:
			// In block 2, the test bank sends some more ether to account #1.
			// acc1Addr passes it on to account #2.
			tx1, _ := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), acc1Addr, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, testKey)
			tx2, _ := types.SignTx(types.NewTransaction(block.TxNonce(acc1Addr), acc2Addr, uint256.NewInt(1000), params.TxGas, nil, nil), *signer, acc1Key)
			block.AddTx(tx1)
			block.AddTx(tx2)
		case 2:
			// Block 3 is empty but was mined by account #2.
			block.SetCoinbase(acc2Addr)
			block.SetExtra([]byte("yeehaw"))
		case 3:
			// Block 4 includes blocks 2 and 3 as uncle headers (with modified extra data).
			b2 := block.PrevBlock(1).Header()
			b2.Extra = []byte("foo")
			block.AddUncle(b2)
			b3 := block.PrevBlock(2).Header()
			b3.Extra = []byte("foo")
			block.AddUncle(b3)
		}
	}
	// Assemble the test environment
	m := mockWithGenerator(t, 4, generator)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	expect := map[uint64]string{
		0: `[]`,
		1: `[{"blockHash":"0x63b978611c906a61e4a8333fedeea8d62a1c869fc9a19acf6ed0cc5139247eda","blockNumber":"0x1","contractAddress":null,"cumulativeGasUsed":"0x5208","effectiveGasPrice":"0x0","from":"0x71562b71999873db5b286df957af199ec94617f7","gasUsed":"0x5208","logs":[],"logsBloom":"0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","status":"0x1","to":"0x703c4b2bd70c169f5717101caee543299fc946c7","transactionHash":"0x9ca7a9e6bf23353fc5ac37f5c5676db1accec4af83477ac64cdcaa37f3a837f9","transactionIndex":"0x0","type":"0x0"}]`,
		2: `[{"blockHash":"0xd3294fcc342ff74be4ae07fb25cd3b2fbb6c2b7830f212ee0723da956e70e099","blockNumber":"0x2","contractAddress":null,"cumulativeGasUsed":"0x5208","effectiveGasPrice":"0x0","from":"0x71562b71999873db5b286df957af199ec94617f7","gasUsed":"0x5208","logs":[],"logsBloom":"0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","status":"0x1","to":"0x703c4b2bd70c169f5717101caee543299fc946c7","transactionHash":"0xf190eed1578cdcfe69badd05b7ef183397f336dc3de37baa4adbfb4bc657c11e","transactionIndex":"0x0","type":"0x0"},{"blockHash":"0xd3294fcc342ff74be4ae07fb25cd3b2fbb6c2b7830f212ee0723da956e70e099","blockNumber":"0x2","contractAddress":null,"cumulativeGasUsed":"0xa410","effectiveGasPrice":"0x0","from":"0x703c4b2bd70c169f5717101caee543299fc946c7","gasUsed":"0x5208","logs":[],"logsBloom":"0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","status":"0x1","to":"0x0d3ab14bbad3d99f4203bd7a11acb94882050e7e","transactionHash":"0x309a030e44058e435a2b01302006880953e2c9319009db97013eb130d7a24eab","transactionIndex":"0x1","type":"0x0"}]`,
		3: `[]`,
		4: `[]`,
	}
	err := m.DB.View(m.Ctx, func(tx kv.Tx) error {
		for i := uint64(0); i <= rawdb.ReadCurrentHeader(tx).Number.Uint64(); i++ {
			block := rawdb.ReadHeaderByNumber(tx, i)

			receiptsFromBlock, err := api.GetBlockReceiptsByBlockHash(context.Background(), block.Hash())
			if err != nil {
				return err
			}

			a, err := json.Marshal(receiptsFromBlock)
			if err != nil {
				return err
			}
			assert.JSONEq(t, expect[block.Number.Uint64()], string(a))
		}
		return nil
	})

	require.NoError(t, err)
}

// Logs in erigon_getBlockReceiptsByBlockHash carry blockTimestamp, as in eth_getBlockReceipts.
func TestGetBlockReceiptsByBlockHashLogsHaveBlockTimestamp(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	var header *types.Header
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		header = rawdb.ReadHeaderByNumber(tx, 10)
		return nil
	}))

	receipts, err := api.GetBlockReceiptsByBlockHash(m.Ctx, header.Hash())
	require.NoError(t, err)
	var n int
	for _, r := range receipts {
		for _, l := range r.Logs {
			require.Equal(t, new(hexutil.Uint64(header.Time)), l.BlockTimestamp)
			n++
		}
	}
	require.NotZero(t, n, "the block must have logs")
}

// TestGetLogs_RangeLimitExceeded verifies that eth_getLogs returns an error when the
// requested block range exceeds rangeLimit.
func TestGetLogs_RangeLimitExceeded(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ethApi := newEthApiForTest(newBaseApiWithLimits(m, 5, 0, 0), m.DB, nil, nil)
	_, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	})
	require.Error(t, err)

	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
	assert.Equal(t, errExceedBlockRange+": 5", rpcErr.Error())
}

// TestGetLogs_RangeLimitOk verifies that eth_getLogs succeeds when the requested block
// range is within rangeLimit.
func TestGetLogs_RangeLimitOk(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ethApi := newEthApiForTest(newBaseApiWithLimits(m, 11, 0, 0), m.DB, nil, nil)
	logs, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	})
	require.NoError(t, err)
	assert.NotEmpty(t, logs)
}

// TestGetLogs_MaxResultsOk verifies that eth_getLogs succeeds when maxResults is
// unlimited (0).
func TestGetLogs_MaxResultsOk(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ethApi := newEthApiForTest(newBaseApiWithLimits(m, 0, 0, 0), m.DB, nil, nil)
	logs, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	})
	require.NoError(t, err)
	assert.NotEmpty(t, logs)
}

// TestGetLogs_MaxResultsExceeded verifies that eth_getLogs returns invalid params
// when the matching log count exceeds maxResults.
func TestGetLogs_MaxResultsExceeded(t *testing.T) {
	m, _, contractAddr, _ := chainWithDeployedContract(t)
	ethApi := newEthApiForTest(newBaseApiWithLimits(m, 0, 1, 0), m.DB, nil, nil)
	_, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(rpc.LatestBlockNumber.Int64()),
		Addresses: common.Addresses{contractAddr},
	})
	require.Error(t, err)

	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
	assert.Equal(t, errExceedLogResults+": 1", rpcErr.Error())
}

// TestGetLogs_LogQueryLimitExceeded verifies that eth_getLogs returns invalid params
// when the filter has more addresses, or more alternatives in one topic position,
// than logQueryLimit.
func TestGetLogs_LogQueryLimitExceeded(t *testing.T) {
	cases := []struct {
		name string
		crit filters.FilterCriteria
	}{
		{"addresses", filters.FilterCriteria{Addresses: make(common.Addresses, 3)}},
		{"topics", filters.FilterCriteria{Topics: [][]common.Hash{make([]common.Hash, 3)}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, _, _ := rpcdaemontest.CreateTestExecModule(t)
			ethApi := newEthApiForTest(newBaseApiWithLimits(m, 0, 0, 2), m.DB, nil, nil)
			tc.crit.FromBlock, tc.crit.ToBlock = big.NewInt(0), big.NewInt(10)
			_, err := ethApi.GetLogs(context.Background(), tc.crit)
			require.Error(t, err)

			var rpcErr rpc.Error
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
			assert.Equal(t, fmt.Sprintf(errExceedLogQueryLimit, 2), rpcErr.Error())
		})
	}
}

// TestGetLogs_LogQueryLimitAtLimit verifies that filters with exactly
// logQueryLimit addresses or topic alternatives are accepted.
func TestGetLogs_LogQueryLimitAtLimit(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ethApi := newEthApiForTest(newBaseApiWithLimits(m, 0, 0, 2), m.DB, nil, nil)
	_, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
		Addresses: make(common.Addresses, 2),
		Topics:    [][]common.Hash{make([]common.Hash, 2)},
	})
	require.NoError(t, err)
}

// TestGetLogs_LogQueryLimitUnlimited verifies that logQueryLimit<=0 disables the
// addresses/topics cap.
func TestGetLogs_LogQueryLimitUnlimited(t *testing.T) {
	for _, limit := range []int{0, -1} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			m, _, _ := rpcdaemontest.CreateTestExecModule(t)
			ethApi := newEthApiForTest(newBaseApiWithLimits(m, 0, 0, limit), m.DB, nil, nil)
			_, err := ethApi.GetLogs(context.Background(), filters.FilterCriteria{
				FromBlock: big.NewInt(0),
				ToBlock:   big.NewInt(10),
				Addresses: make(common.Addresses, 1500),
				Topics:    [][]common.Hash{make([]common.Hash, 1500)},
			})
			require.NoError(t, err)
		})
	}
}

// The erigon log endpoints apply the same --rpc.logs.querylimit as eth_getLogs.
func TestErigonLogsLogQueryLimitExceeded(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiWithLimits(m, 0, 0, 2)
	api := NewErigonAPI(base, m.DB, nil)
	overlay := NewOverlayAPI(base, m.DB, &rpccfg.OverlayApiConfig{GasCap: 1_000_000}, NewOtterscanAPI(base, m.DB, 25))
	calls := map[string]func(filters.FilterCriteria) error{
		"erigon_getLogs": func(crit filters.FilterCriteria) error {
			_, err := api.GetLogs(context.Background(), crit)
			return err
		},
		"erigon_getLatestLogs": func(crit filters.FilterCriteria) error {
			_, err := api.GetLatestLogs(context.Background(), crit, filters.LogFilterOptions{})
			return err
		},
		"overlay_getLogs": func(crit filters.FilterCriteria) error {
			_, err := overlay.GetLogs(context.Background(), crit, nil, nil)
			return err
		},
	}
	cases := map[string]filters.FilterCriteria{
		"addresses": {Addresses: make(common.Addresses, 3)},
		"topics":    {Topics: [][]common.Hash{make([]common.Hash, 3)}},
	}
	for method, call := range calls {
		for name, crit := range cases {
			t.Run(method+"/"+name, func(t *testing.T) {
				crit.FromBlock, crit.ToBlock = big.NewInt(0), big.NewInt(10)
				err := call(crit)

				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
				assert.Equal(t, fmt.Sprintf(errExceedLogQueryLimit, 2), rpcErr.Error())
			})
		}
	}
}

func TestErigonGetLatestLogsLogQueryLimitBoundsTheIndexQuery(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiWithLimits(m, 0, 0, 2), m.DB, nil)
	a, b, c, d := common.HexToHash("0x1"), common.HexToHash("0x2"), common.HexToHash("0x3"), common.HexToHash("0x4")
	twoPositions := filters.FilterCriteria{Topics: [][]common.Hash{{a, b}, {c, d}}}

	t.Run("in order", func(t *testing.T) {
		_, err := api.GetLatestLogs(context.Background(), twoPositions, filters.LogFilterOptions{})
		require.NoError(t, err)
	})
	t.Run("ignore topics order", func(t *testing.T) {
		_, err := api.GetLatestLogs(context.Background(), twoPositions, filters.LogFilterOptions{IgnoreTopicsOrder: true})

		var rpcErr rpc.Error
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, fmt.Sprintf(errExceedLogQueryLimit, 2), rpcErr.Error())
	})
	t.Run("too many positions", func(t *testing.T) {
		positions := make([][]common.Hash, filters.MaxTopicPositions+1)
		for i := range positions {
			positions[i] = []common.Hash{a, b}
		}
		_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{Topics: positions}, filters.LogFilterOptions{})

		var rpcErr rpc.Error
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
	})
	t.Run("ignore topics order with many positions", func(t *testing.T) {
		positions := [][]common.Hash{{a}, {b}, {a}, {b}, {a}}
		_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{Topics: positions}, filters.LogFilterOptions{IgnoreTopicsOrder: true})
		require.NoError(t, err)
	})
}

func TestOverlayGetLogsTooManyTopicPositions(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiWithLimits(m, 0, 0, 2)
	overlay := NewOverlayAPI(base, m.DB, &rpccfg.OverlayApiConfig{GasCap: 1_000_000}, NewOtterscanAPI(base, m.DB, 25))
	positions := make([][]common.Hash, filters.MaxTopicPositions+1)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(10), Topics: positions}

	_, err := overlay.GetLogs(context.Background(), crit, nil, nil)

	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
}

// TestGetLatestLogs_LogCountExceedsMaxResults verifies that erigon_getLatestLogs
// returns an error when the requested logCount exceeds getLogsMaxResults.
func TestGetLatestLogs_LogCountExceedsMaxResults(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiWithLimits(m, 0, 5, 0), m.DB, nil)
	_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{}, filters.LogFilterOptions{
		LogCount: 10,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), errRequestedLogCountExceedsLimit)
}

// TestGetLatestLogs_BlockCountExceedsRangeLimit verifies that erigon_getLatestLogs
// returns an error when the requested blockCount exceeds rangeLimit.
func TestGetLatestLogs_BlockCountExceedsRangeLimit(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiWithLimits(m, 5, 0, 0), m.DB, nil)
	_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{}, filters.LogFilterOptions{
		BlockCount: 10,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), errRequestedBlockCountExceedsLimit)
}

// TestGetLatestLogs_ExplicitRangeExceedsLimit verifies that erigon_getLatestLogs
// returns an error when an explicit fromBlock/toBlock range exceeds rangeLimit and
// no logCount/blockCount is specified.
func TestGetLatestLogs_ExplicitRangeExceedsLimit(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiWithLimits(m, 5, 0, 0), m.DB, nil)
	_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	}, filters.LogFilterOptions{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), errExceedBlockRange)
}

// TestGetLatestLogs_ExplicitRangeWithLogCount_NoRangeCheck verifies that when
// logCount is set, the explicit fromBlock/toBlock range check is skipped even if
// the range exceeds rangeLimit.
func TestGetLatestLogs_ExplicitRangeWithLogCount_NoRangeCheck(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	// rangeLimit=5, but logCount is set so the range check should be skipped.
	api := NewErigonAPI(newBaseApiWithLimits(m, 5, 0, 0), m.DB, nil)
	_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	}, filters.LogFilterOptions{
		LogCount: 100,
	})
	require.NoError(t, err)
}

// TestGetLatestLogs_ExplicitRangeWithBlockCount_NoRangeCheck verifies that when
// blockCount is set (within rangeLimit), the explicit fromBlock/toBlock range check
// is skipped even if the explicit range exceeds rangeLimit.
func TestGetLatestLogs_ExplicitRangeWithBlockCount_NoRangeCheck(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	// rangeLimit=5, blockCount=3 (≤5 so ok), explicit range 0-10 is skipped.
	api := NewErigonAPI(newBaseApiWithLimits(m, 5, 0, 0), m.DB, nil)
	_, err := api.GetLatestLogs(context.Background(), filters.FilterCriteria{
		FromBlock: big.NewInt(0),
		ToBlock:   big.NewInt(10),
	}, filters.LogFilterOptions{
		BlockCount: 3,
	})
	require.NoError(t, err)
}

func TestErigonGetLogsByHash_UnknownHash_ReturnsNull(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	logs, err := api.GetLogsByHash(m.Ctx, common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111"))
	require.NoError(t, err)
	require.Nil(t, logs)
}

func TestErigonGetLogsByHash_NonCanonicalHash_ReturnsError(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	orphanedBlock := orphanedChain[0].Blocks[0]
	_, err := api.GetLogsByHash(m.Ctx, orphanedBlock.Hash())
	require.EqualError(t, err, fmt.Sprintf("hash %x is not currently canonical", orphanedBlock.Hash()))
}

func TestErigonGetLogsByHash_ReorgedBlock_NotServedFromCache(t *testing.T) {
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1000000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	acc1Key, _ := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	acc1Addr := crypto.PubkeyToAddress(acc1Key.PublicKey)
	signer := types.LatestSignerForChainID(nil)

	shortChain, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		if i == 0 {
			tx, _ := types.SignTx(types.NewTransaction(block.TxNonce(testAddr), acc1Addr, uint256.NewInt(10000), params.TxGas, nil, nil), *signer, testKey)
			block.AddTx(tx)
		}
	})
	require.NoError(t, err)
	longChain, err := m.GenerateChain(4, func(i int, block *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(shortChain))

	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	staleHash := shortChain.Blocks[0].Hash()

	logs, err := api.GetLogsByHash(m.Ctx, staleHash)
	require.NoError(t, err)
	require.Len(t, logs, 1)

	require.NoError(t, m.InsertChain(longChain))

	_, err = api.GetLogsByHash(m.Ctx, staleHash)
	require.EqualError(t, err, fmt.Sprintf("hash %x is not currently canonical", staleHash))
}

// newTestBackend creates a chain with a number of explicitly defined blocks and
// wraps it into a mock backend.
func mockWithGenerator(t *testing.T, blocks int, generator func(int, *blockgen.BlockGen)) *execmoduletester.ExecModuleTester {
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1000000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	if blocks > 0 {
		chain, err := m.GenerateChain(blocks, generator)
		require.NoError(t, err)
		err = m.InsertChain(chain)
		require.NoError(t, err)
	}
	return m
}

// TestGetLogsByHashZeroLogReceipt pins the documented array-per-transaction shape: a
// transaction emitting no logs must serialize as [] and not as null.
func TestGetLogsByHashZeroLogReceipt(t *testing.T) {
	m, chainPack, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	logs, err := api.GetLogsByHash(m.Ctx, chainPack.Blocks[0].Hash())
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotNil(t, logs[0])

	encoded, err := json.Marshal(logs)
	require.NoError(t, err)
	assert.JSONEq(t, `[[]]`, string(encoded))
}

// TestErigonGetLogsByBlockHashRequiresACanonicalBlock pins that a reorged-out sibling
// is not served the logs of the canonical block at its height.
func TestErigonGetLogsByBlockHashRequiresACanonicalBlock(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	unknown := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	logs, err := api.GetLogs(m.Ctx, filters.FilterCriteria{BlockHash: &unknown})
	require.ErrorContains(t, err, "block not found")
	require.Nil(t, logs)

	orphaned := orphanedChain[0].Blocks[0].Hash()
	logs, err = api.GetLogs(m.Ctx, filters.FilterCriteria{BlockHash: &orphaned})
	require.ErrorContains(t, err, "block not found")
	require.Nil(t, logs)
}

// TestErigonGetLatestLogsByBlockHashRequiresACanonicalBlock pins that a reorged-out
// sibling is not served the logs of the canonical block at its height.
func TestErigonGetLatestLogsByBlockHashRequiresACanonicalBlock(t *testing.T) {
	m, chain, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	opts := filters.LogFilterOptions{LogCount: 10}

	canonical := chain.Blocks[0].Hash()
	_, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{BlockHash: &canonical}, opts)
	require.NoError(t, err)

	orphaned := orphanedChain[0].Blocks[0].Hash()
	logs, err := api.GetLatestLogs(m.Ctx, filters.FilterCriteria{BlockHash: &orphaned}, opts)
	require.ErrorContains(t, err, "block not found")
	require.Nil(t, logs)

	unknown := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	logs, err = api.GetLatestLogs(m.Ctx, filters.FilterCriteria{BlockHash: &unknown}, opts)
	require.ErrorContains(t, err, "block not found")
	require.Nil(t, logs)
}

// TestGetLogsByHashIncludesBlockTimestamp pins that erigon_getLogsByHash reports the
// same blockTimestamp erigon_getLogs reports for the same log.
func TestGetLogsByHashIncludesBlockTimestamp(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	expected, err := api.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())})
	require.NoError(t, err)
	require.NotEmpty(t, expected)

	byHash, err := api.GetLogsByHash(m.Ctx, expected[0].BlockHash)
	require.NoError(t, err)

	var seen int
	for _, txLogs := range byHash {
		for _, l := range txLogs {
			require.Equal(t, expected[0].BlockTimestamp, l.BlockTimestamp)
			require.NotZero(t, *l.BlockTimestamp)
			seen++
		}
	}
	require.NotZero(t, seen)
}

// TestGetLogsByHashCachedReceiptsIncludeBlockTimestamp pins that a call served from the
// block receipts cache reports the same logs, and the same blockTimestamp, as the call
// that filled the cache.
func TestGetLogsByHashCachedReceiptsIncludeBlockTimestamp(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	probe := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	withLogs, err := probe.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())})
	require.NoError(t, err)
	require.NotEmpty(t, withLogs)
	hash := withLogs[0].BlockHash

	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	_, cached := api.getCachedReceipts(m.Ctx, hash)
	require.False(t, cached)

	uncachedLogs, err := api.GetLogsByHash(m.Ctx, hash)
	require.NoError(t, err)
	_, cached = api.getCachedReceipts(m.Ctx, hash)
	require.True(t, cached)

	cachedLogs, err := api.GetLogsByHash(m.Ctx, hash)
	require.NoError(t, err)
	require.Equal(t, uncachedLogs, cachedLogs)

	var seen int
	for _, txLogs := range cachedLogs {
		for _, l := range txLogs {
			require.NotZero(t, *l.BlockTimestamp)
			seen++
		}
	}
	require.NotZero(t, seen)
}

// newLatestLogsTestChain inserts one block with three txs that each emit one log.
func newLatestLogsTestChain(t *testing.T) *execmoduletester.ExecModuleTester {
	t.Helper()
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	signer := types.LatestSignerForChainID(nil)
	c, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
		for _, topic := range []common.Hash{{0x11}, {0x22}, {0x33}} {
			logOnCreate := append(append([]byte{0x7f}, topic[:]...), 0x60, 0x00, 0x60, 0x00, 0xa1, 0x00) // PUSH32 topic PUSH1 0 PUSH1 0 LOG1 STOP
			txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))
	return m
}

func TestErigonGetLatestLogsBlockLogIndex(t *testing.T) {
	for _, rcache := range []bool{false, true} {
		t.Run(fmt.Sprintf("rcache=%t", rcache), func(t *testing.T) {
			if rcache {
				enableHistoricalRCache(t)
			}
			m := newLatestLogsTestChain(t)
			crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
			want, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, crit))
			require.NoError(t, err)
			require.Len(t, want, 3)
			slices.Reverse(want)

			var bodyCalls int
			base := newBaseApiForTest(m)
			base._blockReader = countingBodyReader{base._blockReader, &bodyCalls}
			api := NewErigonAPI(base, m.DB, nil)
			if rcache {
				requirePersistedReceipt(t, m, api.BaseAPI)
			}
			got, err := api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 3})
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Zero(t, bodyCalls)
		})
	}
}

func TestGetLogsTakesTxnHashesFromBlockTxnHashesCache(t *testing.T) {
	enableHistoricalRCache(t)
	m := newLatestLogsTestChain(t)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
	want, err := logsOf(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil).GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.Len(t, want, 3)
	requirePersistedReceipt(t, m, newBaseApiForTest(m))

	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			var hashCalls int
			reader := countingTxnHashReader{m.BlockReader, &hashCalls}
			base := NewBaseApi(nil, m.StateCache, reader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
			if cached {
				tx, err := m.DB.BeginTemporalRo(m.Ctx)
				require.NoError(t, err)
				defer tx.Rollback()
				_, err = base.readBlockTxnHashes(m.Ctx, tx, want[0].BlockHash, 1)
				require.NoError(t, err)
			}
			got, err := logsOf(newEthApiForTest(base, m.DB, nil, nil).GetLogs(m.Ctx, crit))
			require.NoError(t, err)
			require.Equal(t, want, got)
			if cached {
				require.Zero(t, hashCalls)
			} else {
				require.Equal(t, 3, hashCalls)
			}
		})
	}
}

type countingTxnHashReader struct {
	dbservices.FullBlockReader
	calls *int
}

func (r countingTxnHashReader) TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, txNum uint64, txIndex int) (common.Hash, bool, error) {
	*r.calls++
	return r.FullBlockReader.TxnHashByIdxInBlock(ctx, tx, blockNum, txNum, txIndex)
}

type countingBodyReader struct {
	dbservices.FullBlockReader
	calls *int
}

func (r countingBodyReader) BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Body, error) {
	*r.calls++
	return r.FullBlockReader.BodyWithTransactions(ctx, tx, hash, blockHeight)
}

func enableHistoricalRCache(t *testing.T) {
	saved, assertEnabled := statecfg.Schema.RCacheDomain, dbg.AssertEnabled
	statecfg.EnableHistoricalRCache()
	dbg.AssertEnabled = false // asserts turn off serving persisted receipts
	t.Cleanup(func() { statecfg.Schema.RCacheDomain, dbg.AssertEnabled = saved, assertEnabled })
}

// requirePersistedReceipt checks that block 1's first receipt is served from the persistent cache.
func requirePersistedReceipt(t *testing.T, m *execmoduletester.ExecModuleTester, base *BaseAPI) {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	header, err := base._blockReader.HeaderByNumber(m.Ctx, tx, 1)
	require.NoError(t, err)
	txNum, err := base._txNumReader.Min(m.Ctx, tx, 1)
	require.NoError(t, err)
	_, ok, err := base.receiptsGenerator.PersistedReceipt(m.Ctx, tx, header, 0, txNum+1, common.Hash{}, base.receiptsGenerator.ReceiptCacheable(m.Ctx, tx, header))
	require.NoError(t, err)
	require.True(t, ok)
}

type pinnedHeaderByNumberReader struct {
	dbservices.FullBlockReader
}

func (r pinnedHeaderByNumberReader) HeaderByNumber(ctx context.Context, tx kv.Getter, blockNumber uint64) (*types.Header, error) {
	if !carriesOverlayView(tx) {
		return nil, errors.New("header read outside the pinned overlay view")
	}
	return r.FullBlockReader.HeaderByNumber(ctx, tx, blockNumber)
}

// TestErigonGetLatestLogsPinsOverlayView pins that headers and receipts come
// from one view: a header read from the committed tx next to a receipt read
// through a newer overlay can mix two forks during a reorg.
func TestErigonGetLatestLogsPinsOverlayView(t *testing.T) {
	m := newLatestLogsTestChain(t)
	base, _, _, _ := newPublishedOverlayTestBase(t, m)
	base._blockReader = pinnedHeaderByNumberReader{FullBlockReader: base._blockReader}
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}

	t.Run("erigon_getLatestLogs", func(t *testing.T) {
		got, err := NewErigonAPI(base, m.DB, nil).GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{LogCount: 3})
		require.NoError(t, err)
		require.Len(t, got, 3)
	})
	t.Run("eth_getLogs", func(t *testing.T) {
		got, err := logsOf(newEthApiForTest(base, m.DB, nil, nil).GetLogs(m.Ctx, crit))
		require.NoError(t, err)
		require.Len(t, got, 3)
	})
	t.Run("erigon_getLogs", func(t *testing.T) {
		got, err := NewErigonAPI(base, m.DB, nil).GetLogs(m.Ctx, crit)
		require.NoError(t, err)
		require.Len(t, got, 3)
	})
}

func TestErigonGetLogsFromLatest(t *testing.T) {
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	signer := types.LatestSignerForChainID(nil)
	logOnCreate := []byte{0x60, 0x00, 0x60, 0x00, 0xa0, 0x00} // PUSH1 0 PUSH1 0 LOG0 STOP
	c, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))

	latest := big.NewInt(rpc.LatestBlockNumber.Int64())
	logs, err := NewErigonAPI(newBaseApiForTest(m), m.DB, nil).GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: latest, ToBlock: latest})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Equal(t, hexutil.Uint64(2), logs[0].BlockNumber)
}

func TestGetReceiptDoesNotCacheReceiptReadFromAnotherFork(t *testing.T) {
	m := newLatestLogsTestChain(t)
	base, doms, _, _ := newPublishedOverlayTestBase(t, m)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	block, err := base.blockByNumberWithSenders(m.Ctx, tx, 1)
	require.NoError(t, err)
	txNum, err := base._txNumReader.Min(m.Ctx, tx, 1)
	require.NoError(t, err)
	txNum++
	chainConfig, err := base.chainConfig(m.Ctx, tx)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteCanonicalHash(doms.BlockOverlay(), common.Hash{0xf0}, 1))

	_, err = base.receiptsGenerator.GetReceipt(m.Ctx, chainConfig, tx, block.HeaderNoCopy(), block.Transactions()[0], 0, txNum, nil)
	require.NoError(t, err)
	_, cached := base.receiptsGenerator.TryGetCachedReceipt(block.Hash(), txNum, 0)
	require.False(t, cached)
}

// liveCanonicalReader answers CanonicalHash from outside the read view, like RemoteBlockReader.
type liveCanonicalReader struct {
	dbservices.FullBlockReader
	hash common.Hash
}

func (r liveCanonicalReader) CanonicalHash(context.Context, kv.Getter, uint64) (common.Hash, bool, error) {
	return r.hash, true, nil
}

func TestReceiptCacheableOnlyForBlockCanonicalInView(t *testing.T) {
	m := newLatestLogsTestChain(t)
	base, doms, _, _ := newPublishedOverlayTestBase(t, m)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	header, err := base._blockReader.HeaderByNumber(m.Ctx, tx, 1)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteCanonicalHash(doms.BlockOverlay(), common.Hash{0xf0}, 1))
	overlay, _ := base.filters.OverlaySnapshot()
	require.NotNil(t, overlay)

	require.True(t, base.receiptsGenerator.ReceiptCacheable(m.Ctx, rpchelper.PinToOverlay(tx, nil), header))
	require.False(t, base.receiptsGenerator.ReceiptCacheable(m.Ctx, rpchelper.PinToOverlay(tx, overlay), header))
}

func TestGetReceiptChecksCanonicalInReadViewNotLiveBackend(t *testing.T) {
	m := newLatestLogsTestChain(t)
	base, doms, _, _ := newPublishedOverlayTestBase(t, m)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	block, err := base.blockByNumberWithSenders(m.Ctx, tx, 1)
	require.NoError(t, err)
	txNum, err := base._txNumReader.Min(m.Ctx, tx, 1)
	require.NoError(t, err)
	txNum++
	chainConfig, err := base.chainConfig(m.Ctx, tx)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteCanonicalHash(doms.BlockOverlay(), common.Hash{0xf0}, 1))
	gen := receipts.NewGenerator(m.Dirs, liveCanonicalReader{m.BlockReader, block.Hash()}, m.Engine, base.stateCache, time.Minute, base.filters)

	_, err = gen.GetReceipt(m.Ctx, chainConfig, tx, block.HeaderNoCopy(), block.Transactions()[0], 0, txNum, nil)
	require.NoError(t, err)
	_, cached := gen.TryGetCachedReceipt(block.Hash(), txNum, 0)
	require.False(t, cached)
}

// TestGetLogsServesCachedLogsWithoutCopy pins that receipts enter the cache with their logs
// stamped, so a repeated eth_getLogs returns the cached logs themselves.
func TestGetLogsServesCachedLogsWithoutCopy(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(0), ToBlock: big.NewInt(rpc.LatestBlockNumber.Int64())}

	first, err := logsOf(api.GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.NotEmpty(t, first)
	second, err := logsOf(api.GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	require.Len(t, second, len(first))
	for i := range first {
		require.Same(t, first[i], second[i])
		require.NotNil(t, second[i].BlockTimestamp)
	}
}

func TestGetBlockReceiptsByBlockHashRejectsUnknownAndNonCanonicalHash(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)

	unknown := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	_, err := api.GetBlockReceiptsByBlockHash(m.Ctx, unknown)
	require.EqualError(t, err, fmt.Sprintf("block not found %x", unknown))

	orphaned := orphanedChain[0].Blocks[0].Hash()
	_, err = api.GetBlockReceiptsByBlockHash(m.Ctx, orphaned)
	require.EqualError(t, err, fmt.Sprintf("the hash %s is not cannonical", orphaned))
}

// logCount is a budget for the whole call, so the older tx gets only what the newer one left.
