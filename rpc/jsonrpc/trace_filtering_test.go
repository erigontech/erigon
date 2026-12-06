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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

// TestCallBlockParallelMatchesSequential verifies that doCallBlockParallel and
// doCallBlock produce identical trace output for the same block.  Block 6 in
// the test chain has 32 transactions, which is large enough to exercise the
// worker-pool path of doCallBlockParallel.
func TestCallBlockParallelMatchesSequential(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTraceApiForTest(m)

	ctx := context.Background()
	const blockNum = uint64(6) // block 6 has 32 txs (case i=5 in test chain generation)
	traceTypes := []string{TraceTypeTrace}

	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	block, err := m.BlockReader.BlockByNumber(ctx, tx, blockNum)
	require.NoError(t, err)
	require.NotNil(t, block, "block %d not found", blockNum)

	txs := block.Transactions()
	require.Greater(t, len(txs), 1, "block %d must have multiple txs to exercise parallel path", blockNum)

	cfg, err := api.chainConfig(ctx, tx)
	require.NoError(t, err)

	header := block.Header()
	engine := api.engine()
	signer := types.MakeSigner(cfg, blockNum, block.Time())

	// Derive chain rules from the block context (matches how callBlock does it).
	blockCtx := transactions.NewEVMBlockContext(engine, header, true /* requireCanonical */, tx, api._blockReader, cfg)
	rules := blockCtx.Rules(cfg)

	// Build msgs and callParams — identical inputs for both paths.
	msgs := make([]*types.Message, len(txs))
	callParams := make([]TraceCallParam, len(txs))
	for i, txn := range txs {
		txHash := txn.Hash()
		msg, msgErr := txn.AsMessage(*signer, header.BaseFee, rules)
		require.NoError(t, msgErr, "tx %d: AsMessage", i)
		msgs[i] = msg
		callParams[i] = TraceCallParam{txHash: &txHash, traceTypes: traceTypes}
	}

	pNo := blockNum - 1
	parentNo := rpc.BlockNumber(pNo)
	parentHash := block.ParentHash()
	parentNrOrHash := rpc.BlockNumberOrHash{
		BlockNumber:      &parentNo,
		BlockHash:        &parentHash,
		RequireCanonical: true,
	}

	// Set up the state reader at the parent block boundary (= pre-block-6 state).
	stateReader, err := rpchelper.CreateStateReader(ctx, tx, api._blockReader, parentNrOrHash, 0,
		api.stateCache, api._txNumReader)
	require.NoError(t, err)

	hsr, ok := stateReader.(state.HistoricalStateReader)
	require.True(t, ok, "expected HistoricalStateReader")
	baseTxNum := hsr.GetTxNum()

	sc := shards.NewStateCache(32, 0)
	cachedReader := state.NewCachedReader(stateReader, sc)
	noop := state.NewNoopWriter()
	cachedWriter := state.NewCachedWriter(noop, sc)
	ts := state.New(cachedReader)
	defer ts.Close()
	transactions.VersionedBlockState(ts)
	ts.WithTxContext(block.NumberU64(), -1)

	logger := log.New("component", "trace_filtering_test")
	consensusHeaderReader := consensuschain.NewReader(cfg, tx, api._blockReader, logger)
	err = protocol.InitializeBlockExecution(engine.(protocolrules.Engine), consensusHeaderReader,
		block.HeaderNoCopy(), cfg, ts, logger, nil)
	require.NoError(t, err)
	err = ethapi.FinalizeCallTxTo(ts, rules, cachedWriter)
	require.NoError(t, err)

	// Parallel path — creates its own MDBX read transactions per worker; does
	// not modify stateReader/ts, so it is safe to call first.
	parallelResults, err := api.doCallBlockParallel(ctx, tx, baseTxNum, txs, msgs, callParams, header, nil)
	require.NoError(t, err)
	require.Len(t, parallelResults, len(txs))
	for _, tc := range []struct {
		name       string
		startTxNum uint64
		pruned     bool
	}{
		{"worker_history_at_base", baseTxNum, false},
		{"worker_history_after_base", baseTxNum + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api.kv = historyFloorDB{TemporalRoDB: m.DB, startTxNum: tc.startTxNum}
			defer func() { api.kv = m.DB }()
			_, err := api.doCallBlockParallel(ctx, tx, baseTxNum, txs, msgs, callParams, header, nil)
			if tc.pruned {
				require.ErrorIs(t, err, state.ErrPruned)
				require.Contains(t, err.Error(), fmt.Sprintf("requested block %d", blockNum))
			} else {
				require.NoError(t, err)
			}
		})
	}

	// Sequential path — uses the stateReader/cache prepared above.
	sequentialResults, _, err := api.doCallBlock(ctx, tx, stateReader, sc, cachedWriter, cachedReader, state.NewBlockState(nil), txs, msgs,
		callParams, header, parentNrOrHash.RequireCanonical, true /* advanceTxNum */, false /* noBaseFee */, nil, nil)
	require.NoError(t, err)
	require.Len(t, sequentialResults, len(txs))

	// Both paths must produce identical trace output for every transaction.
	for i := range parallelResults {
		parJSON, jsonErr := json.Marshal(parallelResults[i].Trace)
		require.NoError(t, jsonErr)
		seqJSON, jsonErr := json.Marshal(sequentialResults[i].Trace)
		require.NoError(t, jsonErr)
		require.Equal(t, string(seqJSON), string(parJSON),
			"tx %d: parallel and sequential traces differ", i)
	}
}

// TestCallTransactionNilTxnReturnsError reproduces
// https://github.com/erigontech/erigon/issues/22643: at the live chain tip,
// TxnByIdxInBlock can report a txIndex as not found because the body hasn't
// materialized yet. callTransaction must turn that into a JSON-RPC error
// instead of dereferencing the missing transaction.
func TestCallTransactionNilTxnReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTraceApiForTest(m)

	ctx := context.Background()
	const blockNum = uint64(6)

	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	block, err := m.BlockReader.BlockByNumber(ctx, tx, blockNum)
	require.NoError(t, err)
	require.NotNil(t, block, "block %d not found", blockNum)

	chainConfig, err := api.chainConfig(ctx, tx)
	require.NoError(t, err)

	// Far past the last real transaction in the block, so TxnByIdxInBlock
	// finds the body but no matching entry in kv.EthTx and returns ok=false.
	unresolvedTxIndex := len(block.Transactions()) + 1_000_000

	_, err = api.callTransaction(ctx, tx, block.Header(), []string{TraceTypeTrace}, unresolvedTxIndex, chainConfig, nil)
	require.Error(t, err)
}

func testBankFunds() *big.Int {
	n, _ := new(big.Int).SetString("100000000000000000000", 10)
	return n
}

func traceConfigWithWithdrawals() *config.TraceConfig {
	v := true
	return &config.TraceConfig{IncludeWithdrawals: &v}
}

func assertNoWithdrawalTraces(t *testing.T, traces ParityTraces) {
	t.Helper()
	for i := range traces {
		tr := &traces[i]
		action, ok := tr.Action.(*RewardTraceAction)
		require.False(t, ok && action.RewardType == rewardTypeWithdrawal,
			"unexpected withdrawal trace entry")
	}
}

// chainWithWithdrawal builds a one-block PoS chain (Shanghai enabled) that
// includes a single beacon-chain withdrawal of withdrawalGwei to withdrawalAddr.
func chainWithWithdrawal(t *testing.T, withdrawalAddr common.Address, withdrawalGwei uint64) (*execmoduletester.ExecModuleTester, *types.Block) {
	t.Helper()
	bankFunds := testBankFunds()
	gspec := &types.Genesis{
		Config: chain.AllProtocolChanges,
		Alloc:  types.GenesisAlloc{withdrawalAddr: {Balance: bankFunds}},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddWithdrawal(&types.Withdrawal{
			Index:     0,
			Validator: 42,
			Address:   withdrawalAddr,
			Amount:    hexutil.Uint64(withdrawalGwei),
		})
	})
	require.NoError(t, err)
	err = m.InsertChain(generated)
	require.NoError(t, err)
	return m, generated.Blocks[0]
}

// TestBlockWithdrawalTraceEntries verifies that trace_block includes a
// "reward"/"withdrawal" entry for each beacon-chain withdrawal when IncludeWithdrawals is set.
func TestBlockWithdrawalTraceEntries(t *testing.T) {
	const withdrawalGwei = uint64(32_000_000) // 0.032 ETH in Gwei
	withdrawalAddr := common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")

	m, blk := chainWithWithdrawal(t, withdrawalAddr, withdrawalGwei)
	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(blk.NumberU64())

	traces, err := api.Block(context.Background(), n, traceConfigWithWithdrawals())
	require.NoError(t, err)
	require.NotNil(t, traces)

	var wdTraces []ParityTrace
	for _, tr := range traces {
		action, ok := tr.Action.(*RewardTraceAction)
		if ok && action.RewardType == rewardTypeWithdrawal {
			wdTraces = append(wdTraces, tr)
		}
	}
	require.Len(t, wdTraces, 1, "expected one withdrawal trace entry")

	action := wdTraces[0].Action.(*RewardTraceAction)
	require.Equal(t, withdrawalAddr, action.Author)
	require.Equal(t, rewardTypeWithdrawal, action.RewardType)

	expectedWei := new(big.Int).Mul(new(big.Int).SetUint64(withdrawalGwei), big.NewInt(1e9))
	require.Equal(t, expectedWei, action.Value.ToInt())
	require.Equal(t, blk.NumberU64(), *wdTraces[0].BlockNumber)
	require.Equal(t, rewardTraceType, wdTraces[0].Type)

	// Withdrawal entries have no transaction: their hash and position are null.
	require.Nil(t, wdTraces[0].TransactionHash)
	require.Nil(t, wdTraces[0].TransactionPosition)
	encoded, err := jsonstream.Marshal(&wdTraces[0])
	require.NoError(t, err)
	var record map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &record))
	require.Contains(t, record, "transactionHash")
	require.Contains(t, record, "transactionPosition")
	require.JSONEq(t, "null", string(record["transactionHash"]))
	require.JSONEq(t, "null", string(record["transactionPosition"]))
}

// TestBlockWithdrawalNoEntriesWithoutFlag verifies that trace_block does not
// emit withdrawal entries by default (IncludeWithdrawals not set).
func TestBlockWithdrawalNoEntriesWithoutFlag(t *testing.T) {
	const withdrawalGwei = uint64(32_000_000)
	withdrawalAddr := common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")

	m, blk := chainWithWithdrawal(t, withdrawalAddr, withdrawalGwei)
	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(blk.NumberU64())

	traces, err := api.Block(context.Background(), n, nil)
	require.NoError(t, err)
	assertNoWithdrawalTraces(t, traces)
}

// TestBlockWithdrawalNoEntriesPreShanghai verifies that blocks before Shanghai
// (no withdrawals) do not produce any withdrawal trace entries.
func TestBlockWithdrawalNoEntriesPreShanghai(t *testing.T) {
	// Default test chain uses TestChainBerlinConfig which has no ShanghaiTime.
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTraceApiForTest(m)

	// Block 1 is pre-Shanghai on the default test chain.
	n := rpc.BlockNumber(1)
	traces, err := api.Block(context.Background(), n, nil)
	require.NoError(t, err)
	assertNoWithdrawalTraces(t, traces)
}

// TestReplayBlockTransactionsWithdrawalStateDiff verifies that
// trace_replayBlockTransactions returns a synthetic final entry whose
// stateDiff captures the balance increase from beacon-chain withdrawals.
func TestReplayBlockTransactionsWithdrawalStateDiff(t *testing.T) {
	const withdrawalGwei = uint64(1_000_000) // 0.001 ETH in Gwei
	withdrawalAddr := common.HexToAddress("0xcafecafecafecafecafecafecafecafecafecafe")

	m, blk := chainWithWithdrawal(t, withdrawalAddr, withdrawalGwei)
	api := newTraceApiForTest(m)

	n := rpc.BlockNumber(blk.NumberU64())
	bnOrHash := rpc.BlockNumberOrHash{BlockNumber: &n}
	results, err := api.ReplayBlockTransactions(context.Background(), bnOrHash, []string{"stateDiff"}, traceConfigWithWithdrawals())
	require.NoError(t, err)
	require.NotEmpty(t, results)

	// The last entry is the synthetic withdrawal entry (block has no real txs).
	last := results[len(results)-1]
	require.NotNil(t, last.StateDiff)

	internedAddr := internedAddress(withdrawalAddr.Hex())
	wdDiff, ok := last.StateDiff[internedAddr]
	require.True(t, ok, "withdrawal address not found in synthetic stateDiff entry")

	balMap, ok := wdDiff.Balance.(map[string]*StateDiffBalance)
	require.True(t, ok, "balance diff has unexpected type: %T", wdDiff.Balance)
	balDiff := balMap["*"]
	require.NotNil(t, balDiff, "balance diff missing \"*\" key")

	expectedAmountWei := new(big.Int).Mul(new(big.Int).SetUint64(withdrawalGwei), big.NewInt(1e9))
	actualFrom := balDiff.From.ToInt()
	actualTo := balDiff.To.ToInt()
	require.Equal(t, testBankFunds(), actualFrom, "From must equal pre-withdrawal (genesis) balance")
	delta := new(big.Int).Sub(actualTo, actualFrom)
	require.Equal(t, expectedAmountWei, delta,
		"withdrawal balance delta mismatch: from=%s to=%s expected delta=%s", actualFrom, actualTo, expectedAmountWei)

	// Code and nonce must be "=" (unchanged).
	require.Equal(t, "=", wdDiff.Code)
	require.Equal(t, "=", wdDiff.Nonce)
}

// TestReplayBlockTransactionsMultiWithdrawalSameAddr verifies that multiple
// withdrawals to the same address are collapsed into a single stateDiff entry.
func TestReplayBlockTransactionsMultiWithdrawalSameAddr(t *testing.T) {
	const (
		wd1Gwei = uint64(500_000)
		wd2Gwei = uint64(300_000)
	)
	withdrawalAddr := common.HexToAddress("0xbebebebebebebebebebebebebebebebebebebebe")
	gspec := &types.Genesis{
		Config: chain.AllProtocolChanges,
		Alloc:  types.GenesisAlloc{withdrawalAddr: {Balance: testBankFunds()}},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddWithdrawal(&types.Withdrawal{Index: 0, Validator: 42, Address: withdrawalAddr, Amount: hexutil.Uint64(wd1Gwei)})
		b.AddWithdrawal(&types.Withdrawal{Index: 1, Validator: 43, Address: withdrawalAddr, Amount: hexutil.Uint64(wd2Gwei)})
	})
	require.NoError(t, err)
	err = m.InsertChain(generated)
	require.NoError(t, err)
	blk := generated.Blocks[0]

	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(blk.NumberU64())
	bnOrHash := rpc.BlockNumberOrHash{BlockNumber: &n}
	results, err := api.ReplayBlockTransactions(context.Background(), bnOrHash, []string{"stateDiff"}, traceConfigWithWithdrawals())
	require.NoError(t, err)
	require.NotEmpty(t, results)

	last := results[len(results)-1]
	require.NotNil(t, last.StateDiff)

	internedAddr := internedAddress(withdrawalAddr.Hex())
	wdDiff, ok := last.StateDiff[internedAddr]
	require.True(t, ok, "withdrawal address not found in synthetic stateDiff entry")
	require.Len(t, last.StateDiff, 1, "expected one collapsed entry for the repeated address")

	balMap, ok := wdDiff.Balance.(map[string]*StateDiffBalance)
	require.True(t, ok, "balance diff has unexpected type: %T", wdDiff.Balance)
	balDiff := balMap["*"]
	require.NotNil(t, balDiff, "balance diff missing \"*\" key")

	expectedDelta := new(big.Int).Mul(new(big.Int).SetUint64(wd1Gwei+wd2Gwei), big.NewInt(1e9))
	delta := new(big.Int).Sub(balDiff.To.ToInt(), balDiff.From.ToInt())
	require.Equal(t, expectedDelta, delta,
		"multi-withdrawal delta mismatch: from=%s to=%s expected delta=%s",
		balDiff.From.ToInt(), balDiff.To.ToInt(), expectedDelta)
	require.Equal(t, "=", wdDiff.Code)
	require.Equal(t, "=", wdDiff.Nonce)
}

// TestReplayBlockTransactionsWithdrawalNewAddress verifies that a withdrawal to
// an address that did not previously exist produces a "+" stateDiff entry
// (account creation) rather than a "*" modification entry.
func TestReplayBlockTransactionsWithdrawalNewAddress(t *testing.T) {
	const withdrawalGwei = uint64(1_000_000)
	// Address intentionally absent from genesis alloc.
	newAddr := common.HexToAddress("0xaaaabbbbccccddddeeeeffffaaaabbbbccccdddd")
	gspec := &types.Genesis{Config: chain.AllProtocolChanges}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddWithdrawal(&types.Withdrawal{Index: 0, Validator: 42, Address: newAddr, Amount: hexutil.Uint64(withdrawalGwei)})
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(generated.Blocks[0].NumberU64())
	bnOrHash := rpc.BlockNumberOrHash{BlockNumber: &n}
	results, err := api.ReplayBlockTransactions(context.Background(), bnOrHash, []string{"stateDiff"}, traceConfigWithWithdrawals())
	require.NoError(t, err)
	require.NotEmpty(t, results)

	last := results[len(results)-1]
	require.NotNil(t, last.StateDiff)

	wdDiff, ok := last.StateDiff[internedAddress(newAddr.Hex())]
	require.True(t, ok, "withdrawal address not found in synthetic stateDiff entry")

	balMap, ok := wdDiff.Balance.(map[string]*hexutil.U256)
	require.True(t, ok, "expected creation balance map[string]*hexutil.U256, got %T", wdDiff.Balance)
	finalBal := balMap["+"]
	require.NotNil(t, finalBal, "balance missing \"+\" key")

	expectedWei := new(big.Int).Mul(new(big.Int).SetUint64(withdrawalGwei), big.NewInt(1e9))
	require.Equal(t, expectedWei, finalBal.ToInt(), "new-address withdrawal balance mismatch")

	_, codeIsPlus := wdDiff.Code.(map[string]hexutil.Bytes)
	require.True(t, codeIsPlus, "expected code \"+\" creation map, got %T", wdDiff.Code)
	_, nonceIsPlus := wdDiff.Nonce.(map[string]hexutil.Uint64)
	require.True(t, nonceIsPlus, "expected nonce \"+\" creation map, got %T", wdDiff.Nonce)
}

// TestReplayBlockTransactionsMultiWithdrawalNewAddress verifies that multiple
// withdrawals to the same brand-new address are collapsed into a single "+"
// stateDiff entry with the accumulated total balance.
func TestReplayBlockTransactionsMultiWithdrawalNewAddress(t *testing.T) {
	const (
		wd1Gwei = uint64(400_000)
		wd2Gwei = uint64(600_000)
	)
	newAddr := common.HexToAddress("0x1111222233334444555566667777888899990000")
	gspec := &types.Genesis{Config: chain.AllProtocolChanges}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		b.AddWithdrawal(&types.Withdrawal{Index: 0, Validator: 1, Address: newAddr, Amount: hexutil.Uint64(wd1Gwei)})
		b.AddWithdrawal(&types.Withdrawal{Index: 1, Validator: 2, Address: newAddr, Amount: hexutil.Uint64(wd2Gwei)})
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(generated.Blocks[0].NumberU64())
	bnOrHash := rpc.BlockNumberOrHash{BlockNumber: &n}
	results, err := api.ReplayBlockTransactions(context.Background(), bnOrHash, []string{"stateDiff"}, traceConfigWithWithdrawals())
	require.NoError(t, err)
	require.NotEmpty(t, results)

	last := results[len(results)-1]
	require.NotNil(t, last.StateDiff)
	require.Len(t, last.StateDiff, 1, "expected one collapsed entry for the repeated address")

	wdDiff, ok := last.StateDiff[internedAddress(newAddr.Hex())]
	require.True(t, ok, "withdrawal address not found in synthetic stateDiff entry")

	balMap, ok := wdDiff.Balance.(map[string]*hexutil.U256)
	require.True(t, ok, "expected creation balance map[string]*hexutil.U256, got %T", wdDiff.Balance)
	finalBal := balMap["+"]
	require.NotNil(t, finalBal, "balance missing \"+\" key")

	expectedWei := new(big.Int).Mul(new(big.Int).SetUint64(wd1Gwei+wd2Gwei), big.NewInt(1e9))
	require.Equal(t, expectedWei, finalBal.ToInt(), "collapsed new-address withdrawal balance mismatch")
}

// TestReplayBlockTransactionsWithdrawalNoEntriesWithoutFlag verifies that
// trace_replayBlockTransactions does not emit a synthetic withdrawal entry
// by default (IncludeWithdrawals not set).
func TestReplayBlockTransactionsWithdrawalNoEntriesWithoutFlag(t *testing.T) {
	const withdrawalGwei = uint64(1_000_000)
	withdrawalAddr := common.HexToAddress("0xcafecafecafecafecafecafecafecafecafecafe")

	m, blk := chainWithWithdrawal(t, withdrawalAddr, withdrawalGwei)
	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(blk.NumberU64())
	bnOrHash := rpc.BlockNumberOrHash{BlockNumber: &n}

	results, err := api.ReplayBlockTransactions(context.Background(), bnOrHash, []string{"stateDiff"}, nil)
	require.NoError(t, err)
	internedAddr := internedAddress(withdrawalAddr.Hex())
	for _, r := range results {
		if r.StateDiff == nil {
			continue
		}
		_, ok := r.StateDiff[internedAddr]
		require.False(t, ok, "withdrawal stateDiff entry emitted without IncludeWithdrawals flag")
	}
}

// TestTraceGetResolvesTraceAddressPath pins trace_get selector semantics: the
// selector is a call-tree path matched against traceAddress, not a position in
// the flat trace list.
func TestTraceGetResolvesTraceAddressPath(t *testing.T) {
	m := rpcdaemontest.CreateTestExecModuleForTraces(t)
	api := newTraceApiForTest(m)
	ctx := context.Background()
	txHash := common.HexToHash("0xb42edc1d46932ef34be0ba49402dc94e3d2319c066f02945f6828cd344fcfa7b")

	for _, path := range [][]int{{}, {0}, {1}, {0, 0}, {1, 0}} {
		t.Run(fmt.Sprintf("found %v", path), func(t *testing.T) {
			selector := common.SliceMap(path, func(level int) hexutil.Uint64 { return hexutil.Uint64(level) })
			trace, err := api.Get(ctx, txHash, selector, nil)
			require.NoError(t, err)
			require.NotNil(t, trace)
			require.Equal(t, path, trace.TraceAddress)
		})
	}

	for _, selector := range [][]hexutil.Uint64{
		{2},
		{0, 0, 0},
		{1, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		{math.MaxUint64},
		{1, math.MaxUint64},
	} {
		t.Run(fmt.Sprintf("null %v", selector), func(t *testing.T) {
			trace, err := api.Get(ctx, txHash, selector, nil)
			require.NoError(t, err)
			require.Nil(t, trace)
		})
	}

	t.Run("nil selector returns root", func(t *testing.T) {
		trace, err := api.Get(ctx, txHash, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, trace)
		require.Empty(t, trace.TraceAddress)
	})
}

func TestTraceGetUnknownTxReturnsNull(t *testing.T) {
	m := rpcdaemontest.CreateTestExecModuleForTraces(t)
	api := newTraceApiForTest(m)

	trace, err := api.Get(context.Background(), common.HexToHash("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"), []hexutil.Uint64{0}, nil)
	require.NoError(t, err)
	require.Nil(t, trace)
}

func TestParityTracesMarshalFastJSONMatchesReflection(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTraceApiForTest(m)
	for n := rpc.BlockNumber(1); n <= 10; n++ {
		traces, err := api.Block(context.Background(), n, &config.TraceConfig{})
		require.NoError(t, err)
		requireFastJSONMatchesReflection(t, fmt.Sprintf("block %d", n), traces)
	}

	hash := common.HexToHash("0xab")
	num, pos := uint64(7), uint64(2)
	addr := common.HexToAddress("0xc0de")
	u := func(v uint64) hexutil.U256 { return hexutil.U256(*uint256.NewInt(v)) }
	gasUsed := u(21000)
	for name, ts := range map[string]ParityTraces{
		"nil":   nil,
		"empty": {},
		"state gas": {
			{
				Action: &CreateTraceAction{StateGas: new(hexutil.Uint64(100))},
				Result: &CreateTraceResult{StateGasUsed: new(hexutil.Int64(50))}, Type: "create",
			},
			{Action: &CallTraceAction{}, Result: &TraceResult{StateGasUsed: new(hexutil.Int64(-50))}, Type: "call"},
		},
		"zero state gas": {
			{
				Action: &CreateTraceAction{StateGas: new(hexutil.Uint64)},
				Result: &CreateTraceResult{StateGasUsed: new(hexutil.Int64)}, Type: "create",
			},
			{Action: &CallTraceAction{}, Result: &TraceResult{StateGasUsed: new(hexutil.Int64)}, Type: "call"},
		},
		"all kinds": {
			{
				Action:    &CallTraceAction{From: addr, CallType: "delegatecall", Gas: u(1), Input: hexutil.Bytes{1}, To: addr, Value: u(2)},
				BlockHash: &hash, BlockNumber: &num, Result: &TraceResult{GasUsed: &gasUsed, Output: hexutil.Bytes{3}},
				Subtraces: 2, TraceAddress: []int{}, TransactionHash: &hash, TransactionPosition: &pos, Type: "call",
			},
			{
				Action: &CreateTraceAction{From: addr, CreationMethod: "create2", Gas: u(5)},
				Result: &CreateTraceResult{Address: &addr, Code: hexutil.Bytes{0x60}, GasUsed: &gasUsed}, TraceAddress: []int{0, 1}, Type: "create",
			},
			{Action: &CreateTraceAction{}, Error: "Out of gas", Type: "create"},
			{Action: &CreateTraceAction{}, Error: "Reverted", Result: &TraceResult{GasUsed: &gasUsed, Output: hexutil.Bytes{0xde}}, Type: "create"},
			{Action: &SuicideTraceAction{Address: addr, RefundAddress: addr, Balance: u(9)}, TraceAddress: []int{3}, Type: "suicide"},
			{Action: &RewardTraceAction{Author: addr, RewardType: "block", Value: u(2e18)}, BlockHash: &hash, BlockNumber: &num, Type: "reward"},
			{Action: (*CallTraceAction)(nil), Result: (*TraceResult)(nil), Error: "Reverted", Type: "call"},
			{},
		},
	} {
		requireFastJSONMatchesReflection(t, name, ts)
		for i := range ts {
			requireFastJSONMatchesReflection(t, fmt.Sprintf("%s trace %d", name, i), &ts[i])
		}
	}

	stream := jsonstream.Get(nil)
	defer jsonstream.Put(stream)
	err := ParityTraces{{Action: CallTraceAction{}}}.MarshalFastJSONTo(stream)
	require.ErrorContains(t, err, "has no JSON writer")
	require.Empty(t, stream.Buffer(), "an unsupported action fails before the first write")
}

// A localized record always carries transactionHash and transactionPosition, null for a reward,
// while a frame inside a replay envelope carries no localization members.
func TestTraceRecordLocalizationMembers(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newTraceApiForTest(m)
	n := rpc.BlockNumber(1)

	block, err := api.Block(m.Ctx, n, nil)
	require.NoError(t, err)
	blockJSON, err := jsonstream.Marshal(block)
	require.NoError(t, err)
	filter := jsonstream.New(nil)
	require.NoError(t, api.Filter(m.Ctx, TraceFilterRequest{FromBlock: &n, ToBlock: &n}, nil, filter))

	for name, encoded := range map[string][]byte{"trace_block": blockJSON, "trace_filter": filter.Buffer()} {
		var records []map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(encoded, &records), name)
		var rewards int
		for _, r := range records {
			for _, member := range []string{"blockHash", "blockNumber", "transactionHash", "transactionPosition"} {
				require.Contains(t, r, member, name)
			}
			if string(r["type"]) == `"reward"` {
				rewards++
				require.JSONEq(t, "null", string(r["transactionHash"]), name)
				require.JSONEq(t, "null", string(r["transactionPosition"]), name)
			}
		}
		require.Positive(t, rewards, name)
	}

	replay, err := api.ReplayBlockTransactions(m.Ctx, rpc.BlockNumberOrHashWithNumber(n), []string{TraceTypeTrace}, nil)
	require.NoError(t, err)
	replayJSON, err := json.Marshal(replay)
	require.NoError(t, err)
	var envelopes []struct {
		Trace []map[string]json.RawMessage `json:"trace"`
	}
	require.NoError(t, json.Unmarshal(replayJSON, &envelopes))
	require.NotEmpty(t, envelopes)
	for _, envelope := range envelopes {
		require.NotEmpty(t, envelope.Trace)
		for _, frame := range envelope.Trace {
			for _, member := range []string{"blockHash", "blockNumber", "transactionHash", "transactionPosition"} {
				require.NotContains(t, frame, member)
			}
		}
	}
}

type localizedParityTraceFields struct {
	Action              any          `json:"action"`
	BlockHash           *common.Hash `json:"blockHash,omitempty"`
	BlockNumber         *uint64      `json:"blockNumber,omitempty"`
	Error               string       `json:"error,omitempty"`
	Result              any          `json:"result"`
	Subtraces           int          `json:"subtraces"`
	TraceAddress        []int        `json:"traceAddress"`
	TransactionHash     *common.Hash `json:"transactionHash"`
	TransactionPosition *uint64      `json:"transactionPosition"`
	Type                string       `json:"type"`
}

func reflectedParityTrace(tr *ParityTrace) any {
	if tr.BlockHash != nil {
		return localizedParityTraceFields(*tr)
	}
	return tr
}

func requireFastJSONMatchesReflection(t *testing.T, name string, ts jsonstream.Marshaler) {
	t.Helper()
	var reflected any
	switch v := ts.(type) {
	case ParityTraces:
		if v != nil {
			traces := make([]any, len(v))
			for i := range v {
				traces[i] = reflectedParityTrace(&v[i])
			}
			reflected = traces
		}
	case *ParityTrace:
		reflected = reflectedParityTrace(v)
	default:
		t.Fatalf("%s: unexpected %T", name, ts)
	}
	want, err := json.Marshal(reflected)
	require.NoError(t, err, name)
	got, err := jsonstream.Marshal(ts)
	require.NoError(t, err, name)
	require.Equal(t, string(want), string(got), name)
}

func TestCallBlockRewardSystemCallHashError(t *testing.T) {
	contract := common.HexToAddress("0xc0de")
	code := []byte{byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.STOP)}
	genesis := &types.Genesis{Config: chain.TestChainBerlinConfig, Alloc: types.GenesisAlloc{contract: {Code: code, Balance: big.NewInt(0)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	generated, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	api := newTraceApiForTest(m)
	readErr := errors.New("ancestor lookup failed")
	api._blockReader = failHeaderReadBlockReader{FullBlockReader: m.BlockReader, hash: generated.Blocks[2].ParentHash(), err: readErr}
	called := false
	_, _, err = api.callBlock(t.Context(), tx, generated.Blocks[2], nil, m.ChainConfig, nil, func(syscall protocolrules.SystemCall) error {
		called = true
		_, _ = syscall(accounts.InternAddress(contract), nil)
		return nil
	})
	require.True(t, called)
	require.ErrorIs(t, err, readErr)
}

func TestCallBlockRewardSystemCallParentHash(t *testing.T) {
	contract := common.HexToAddress("0xc0de")
	code := []byte{byte(vm.PUSH1), 1, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)}
	genesis := &types.Genesis{Config: chain.TestChainBerlinConfig, Alloc: types.GenesisAlloc{contract: {Code: code, Balance: big.NewInt(0)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	generated, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	api := newTraceApiForTest(m)
	block := generated.Blocks[2]
	api._blockReader = hideHeaderBlockReader{FullBlockReader: m.BlockReader, blockNumber: block.NumberU64() - 1}
	var result []byte
	_, _, err = api.callBlock(t.Context(), tx, block, nil, m.ChainConfig, nil, func(syscall protocolrules.SystemCall) error {
		var err error
		result, err = syscall(accounts.InternAddress(contract), nil)
		return err
	})
	require.NoError(t, err)
	require.Len(t, result, 32)
	require.Equal(t, block.ParentHash(), common.BytesToHash(result))
}

type blockHashRewardEngine struct {
	protocolrules.Engine
	contract accounts.Address
	header   *types.Header
	result   []byte
	called   bool
}

func (e *blockHashRewardEngine) CalculateRewards(_ *chain.Config, header *types.Header, _ []*types.Header, syscall protocolrules.SystemCall) ([]protocolrules.Reward, error) {
	e.called = true
	e.header = header
	e.result, _ = syscall(e.contract, nil)
	return nil, nil
}

func TestTraceBlockRewardMissingAncestor(t *testing.T) {
	for _, offset := range []byte{2, 3} {
		t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
			contract := common.HexToAddress("0xc0de")
			code := []byte{byte(vm.PUSH1), offset, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)}
			genesis := &types.Genesis{Config: chain.TestChainBerlinConfig, Alloc: types.GenesisAlloc{contract: {Code: code, Balance: big.NewInt(0)}}}
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
			generated, err := m.GenerateChain(4, nil)
			require.NoError(t, err)
			require.NoError(t, m.InsertChain(generated))
			api := newTraceApiForTest(m)
			api._blockReader = hideHeaderBlockReader{FullBlockReader: m.BlockReader, blockNumber: 2}
			engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
			api._engine = engine
			_, err = api.Block(t.Context(), rpc.BlockNumber(4), nil)
			require.True(t, engine.called)
			if offset == 2 {
				require.NoError(t, err)
				require.Len(t, engine.result, 32)
				require.Equal(t, generated.Blocks[1].Hash(), common.BytesToHash(engine.result))
			} else {
				require.ErrorContains(t, err, "header 2")
			}
		})
	}
}

func TestTraceBlockRewardFollowsBlockOverrides(t *testing.T) {
	contract := common.HexToAddress("0xc0de")
	// Returns TIMESTAMP, NUMBER and COINBASE as three 32-byte words.
	code := []byte{
		byte(vm.TIMESTAMP), byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.NUMBER), byte(vm.PUSH1), 32, byte(vm.MSTORE),
		byte(vm.COINBASE), byte(vm.PUSH1), 64, byte(vm.MSTORE),
		byte(vm.PUSH1), 96, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	genesis := &types.Genesis{Config: chain.TestChainBerlinConfig, Alloc: types.GenesisAlloc{contract: {Code: code, Balance: big.NewInt(0)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	generated, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	block := generated.Blocks[2]
	overrideTime := block.Time() + 12345
	overrideNumber := block.NumberU64() + 100
	overrideCoinbase := common.HexToAddress("0xfee")
	api := newTraceApiForTest(m)
	engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
	api._engine = engine

	_, err = api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), &config.TraceConfig{
		BlockOverrides: &ethapi.BlockOverrides{
			Time:         newUint64(overrideTime),
			Number:       newBig(overrideNumber),
			FeeRecipient: &overrideCoinbase,
		},
	})
	require.NoError(t, err)

	require.Len(t, engine.result, 96)
	require.Equal(t, common.BigToHash(new(big.Int).SetUint64(overrideTime)), common.BytesToHash(engine.result[:32]), "reward call TIMESTAMP")
	require.Equal(t, common.BigToHash(new(big.Int).SetUint64(overrideNumber)), common.BytesToHash(engine.result[32:64]), "reward call NUMBER")
	require.Equal(t, overrideCoinbase, common.BytesToAddress(engine.result[64:]), "reward call COINBASE")

	require.NotNil(t, engine.header)
	require.Equal(t, block.Hash(), engine.header.Hash(), "CalculateRewards gets the canonical header")
}

func TestTraceBlockRewardBlockHashUnderNumberOverride(t *testing.T) {
	contract := common.HexToAddress("0xc0de")
	const canonicalParent, overrideNumber = 2, 103
	// Returns BLOCKHASH(canonicalParent) and BLOCKHASH(overrideNumber-1).
	code := []byte{
		byte(vm.PUSH1), canonicalParent, byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), overrideNumber - 1, byte(vm.BLOCKHASH), byte(vm.PUSH1), 32, byte(vm.MSTORE),
		byte(vm.PUSH1), 64, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	genesis := &types.Genesis{Config: chain.TestChainBerlinConfig, Alloc: types.GenesisAlloc{contract: {Code: code, Balance: big.NewInt(0)}}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	generated, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	block := generated.Blocks[2]
	require.Equal(t, uint64(canonicalParent+1), block.NumberU64())

	api := newTraceApiForTest(m)
	engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
	api._engine = engine
	_, err = api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), &config.TraceConfig{
		BlockOverrides: &ethapi.BlockOverrides{Number: newBig(overrideNumber)},
	})
	require.NoError(t, err)

	require.Len(t, engine.result, 64)
	require.Equal(t, block.ParentHash(), common.BytesToHash(engine.result[:32]), "real parent at its canonical height")
	require.Equal(t, common.Hash{}, common.BytesToHash(engine.result[32:]), "no block at the synthetic parent height")
}

func TestTraceBlockRewardsKeepCanonicalBlock(t *testing.T) {
	m := execmoduletester.New(t)
	generated, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		if i == 2 {
			uncle := b.PrevBlock(1).Header()
			uncle.Extra = []byte("uncle")
			b.AddUncle(uncle)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	block := generated.Blocks[2]
	require.False(t, block.Header().Difficulty.IsZero(), "the chain must be PoW")
	api := newTraceApiForTest(m)
	api._engine = merge.New(m.Engine)

	rewards := func(overrides *ethapi.BlockOverrides) []RewardTraceAction {
		traces, err := api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), &config.TraceConfig{BlockOverrides: overrides})
		require.NoError(t, err)
		var actions []RewardTraceAction
		for _, trace := range traces {
			if action, ok := trace.Action.(*RewardTraceAction); ok {
				actions = append(actions, *action)
			}
		}
		return actions
	}
	want := rewards(nil)
	require.Len(t, want, 2, "block and uncle rewards")
	feeRecipient := common.HexToAddress("0xfee")

	for name, overrides := range map[string]*ethapi.BlockOverrides{
		"number ahead":    {Number: newBig(block.NumberU64() + 100)},
		"zero difficulty": {Difficulty: newBig(0)},
		"fee recipient":   {FeeRecipient: &feeRecipient},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, want, rewards(overrides))
		})
	}
}

func TestTraceFilterRewardsMatchTraceBlockUnderFeeRecipient(t *testing.T) {
	m := execmoduletester.New(t)
	generated, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		if i == 2 {
			b.SetCoinbase(common.HexToAddress("0xc01"))
			uncle := b.PrevBlock(1).Header()
			uncle.Extra = []byte("uncle")
			b.AddUncle(uncle)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	api := newTraceApiForTest(m)
	block := generated.Blocks[2]
	n := rpc.BlockNumber(block.NumberU64())
	feeRecipient := common.HexToAddress("0xfee")
	traceConfig := &config.TraceConfig{BlockOverrides: &ethapi.BlockOverrides{FeeRecipient: &feeRecipient}}

	traces, err := api.Block(t.Context(), n, traceConfig)
	require.NoError(t, err)
	var want []RewardTraceAction
	for _, trace := range traces {
		if action, ok := trace.Action.(*RewardTraceAction); ok {
			want = append(want, *action)
		}
	}
	require.Len(t, want, 2, "block and uncle rewards")

	filterRewards := func(req TraceFilterRequest) []RewardTraceAction {
		stream := jsonstream.New(nil)
		require.NoError(t, api.Filter(t.Context(), req, traceConfig, stream))
		var records []struct {
			Type   string          `json:"type"`
			Action json.RawMessage `json:"action"`
		}
		require.NoError(t, json.Unmarshal(stream.Buffer(), &records))
		var actions []RewardTraceAction
		for _, r := range records {
			if r.Type == "reward" {
				var action RewardTraceAction
				require.NoError(t, json.Unmarshal(r.Action, &action))
				actions = append(actions, action)
			}
		}
		return actions
	}
	require.Equal(t, want, filterRewards(TraceFilterRequest{FromBlock: &n, ToBlock: &n}))
	coinbase := block.Coinbase()
	require.Equal(t, coinbase, want[0].Author)
	require.Equal(t, want[:1], filterRewards(TraceFilterRequest{FromBlock: &n, ToBlock: &n, ToAddress: []*common.Address{&coinbase}}))
}

// rewardWriteFinalizeEngine SSTOREs through the block-end syscall during insert so
// history after the reward txNum differs from history at the block-end txNum.
type rewardWriteFinalizeEngine struct {
	protocolrules.Engine
	contract  accounts.Address
	writeData []byte
}

func (e *rewardWriteFinalizeEngine) Finalize(config *chain.Config, header *types.Header, ts *state.TransactionState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chainReader protocolrules.ChainReader,
	syscall protocolrules.SystemCall, skipReceiptsEval bool, logger log.Logger,
) (types.FlatRequests, error) {
	if _, err := syscall(e.contract, e.writeData); err != nil {
		return nil, err
	}
	return e.Engine.Finalize(config, header, ts, uncles, receipts, withdrawals, chainReader, syscall, skipReceiptsEval, logger)
}

func (e *rewardWriteFinalizeEngine) FinalizeAndAssemble(config *chain.Config, header *types.Header, ts *state.TransactionState,
	txs types.Transactions, uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal,
	chainReader protocolrules.ChainReader, syscall protocolrules.SystemCall, call protocolrules.Call, logger log.Logger,
) (*types.Block, types.FlatRequests, error) {
	// GenerateChain uses FinalizeAndAssemble; InsertChain uses Finalize. Keep the
	// 0xff write on both paths so the produced block's state root matches.
	if _, err := syscall(e.contract, e.writeData); err != nil {
		return nil, nil, err
	}
	return e.Engine.FinalizeAndAssemble(config, header, ts, txs, uncles, receipts, withdrawals, chainReader, syscall, call, logger)
}

// TestCallBlockParallelRewardSeesPostTxState pins issue #26963: when
// trace_block takes the parallel path, the reward system call must still see
// storage written by user transactions in the block, not the pre-block value
// and not the value the insert-time reward call wrote afterward.
func TestCallBlockParallelRewardSeesPostTxState(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddr := crypto.PubkeyToAddress(bankKey.PublicKey)
	contract := common.HexToAddress("0x00000000000000000000000000000000000c0de0")
	// Non-empty calldata → SSTORE(0, CALLDATALOAD(0)). Empty calldata → return SLOAD(0).
	code := []byte{
		byte(vm.CALLDATASIZE), byte(vm.ISZERO),
		byte(vm.PUSH1), 12, byte(vm.JUMPI),
		byte(vm.PUSH1), 0, byte(vm.CALLDATALOAD),
		byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.STOP),
		byte(vm.JUMPDEST), // pc 12
		byte(vm.PUSH1), 0, byte(vm.SLOAD),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	bankFunds, ok := new(big.Int).SetString("100000000000000000000", 10)
	require.True(t, ok)
	genesis := &types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			bankAddr: {Balance: bankFunds},
			contract: {Code: code, Balance: big.NewInt(0)},
		},
	}
	// Insert-time Finalize writes 0xff after the user txs. History opened at
	// baseTxNum+len(txs)+1 would see that value; the block-end txNum must not.
	insertEngine := &rewardWriteFinalizeEngine{
		Engine:    ethash.NewFaker(),
		contract:  accounts.InternAddress(contract),
		writeData: common.LeftPadBytes([]byte{0xff}, 32),
	}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(genesis),
		execmoduletester.WithKey(bankKey),
		execmoduletester.WithEngine(insertEngine),
	)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for i := range 2 {
			txn, signErr := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    b.TxNonce(bankAddr),
					GasLimit: 100000,
					To:       &contract,
					Value:    *uint256.NewInt(0),
					// Distinct values so a wrong block-end txNum (e.g. last-tx
					// instead of after all txs) fails the assertion below.
					Data: common.LeftPadBytes([]byte{byte(i + 1)}, 32),
				},
				GasPrice: *uint256.NewInt(1),
			}, *signer, bankKey)
			require.NoError(t, signErr)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	block := generated.Blocks[0]
	require.Greater(t, len(block.Transactions()), 1)

	api := newTraceApiForTest(m)
	engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
	api._engine = engine

	_, err = api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), nil)
	require.NoError(t, err)
	require.True(t, engine.called)
	require.Len(t, engine.result, 32)
	require.Equal(t, common.BytesToHash([]byte{0x02}), common.BytesToHash(engine.result),
		"reward syscall must read the last user-tx value, not the insert-time reward write")
}

// TestCallBlockRewardSeesBlockOverrideTimestamp pins that reward syscalls that
// depend on overridden tx writes stay on the sequential path. Parallel history
// would still hold the canonical TIMESTAMP values.
func TestCallBlockRewardSeesBlockOverrideTimestamp(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddr := crypto.PubkeyToAddress(bankKey.PublicKey)
	contract := common.HexToAddress("0x00000000000000000000000000000000000c0de1")
	// Non-empty calldata → SSTORE(0, TIMESTAMP). Empty calldata → return SLOAD(0).
	code := []byte{
		byte(vm.CALLDATASIZE), byte(vm.ISZERO),
		byte(vm.PUSH1), 10, byte(vm.JUMPI),
		byte(vm.TIMESTAMP),
		byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.STOP),
		byte(vm.JUMPDEST), // pc 10
		byte(vm.PUSH1), 0, byte(vm.SLOAD),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	bankFunds, ok := new(big.Int).SetString("100000000000000000000", 10)
	require.True(t, ok)
	genesis := &types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			bankAddr: {Balance: bankFunds},
			contract: {Code: code, Balance: big.NewInt(0)},
		},
	}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(genesis),
		execmoduletester.WithKey(bankKey),
	)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for range 2 {
			txn, signErr := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    b.TxNonce(bankAddr),
					GasLimit: 100000,
					To:       &contract,
					Value:    *uint256.NewInt(0),
					Data:     []byte{0x01},
				},
				GasPrice: *uint256.NewInt(1),
			}, *signer, bankKey)
			require.NoError(t, signErr)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	block := generated.Blocks[0]
	require.Greater(t, len(block.Transactions()), 1)
	canonicalTime := block.Time()
	overrideTime := canonicalTime + 12345

	api := newTraceApiForTest(m)
	engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
	api._engine = engine

	_, err = api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), &config.TraceConfig{
		BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(overrideTime)},
	})
	require.NoError(t, err)
	require.True(t, engine.called)
	require.Len(t, engine.result, 32)
	require.Equal(t, common.BigToHash(new(big.Int).SetUint64(overrideTime)), common.BytesToHash(engine.result),
		"reward syscall must see TIMESTAMP from BlockOverrides, not the canonical header time %d", canonicalTime)
}

// TestCallBlockRewardIgnoresCanonicalWritesUnderTimeOverride pins that
// overridden replay must not advance the history reader. Canonical txs write
// only when TIMESTAMP matches the mined time; an override skips those writes,
// so the reward must still see the empty slot rather than a history leak.
func TestCallBlockRewardIgnoresCanonicalWritesUnderTimeOverride(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddr := crypto.PubkeyToAddress(bankKey.PublicKey)
	contract := common.HexToAddress("0x00000000000000000000000000000000000c0de2")
	// Non-empty calldata: if TIMESTAMP < 1000 then SSTORE(0, 1); else STOP.
	// Empty calldata: return SLOAD(0). Mined blocks use small timestamps so the
	// store fires on insert; an override of 12355 skips it.
	// LT compares the top stack item with the next, so push 1000 first, then
	// TIMESTAMP, yielding TIMESTAMP < 1000. pc 14 = store path, pc 21 = read path.
	code := []byte{
		byte(vm.CALLDATASIZE), byte(vm.ISZERO),
		byte(vm.PUSH1), 21, byte(vm.JUMPI),
		byte(vm.PUSH2), 0x03, 0xe8, // 1000
		byte(vm.TIMESTAMP),
		byte(vm.LT),
		byte(vm.PUSH1), 14, byte(vm.JUMPI),
		byte(vm.STOP),
		byte(vm.JUMPDEST), // pc 14
		byte(vm.PUSH1), 1,
		byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.STOP),
		byte(vm.JUMPDEST), // pc 21
		byte(vm.PUSH1), 0, byte(vm.SLOAD),
		byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	bankFunds, ok := new(big.Int).SetString("100000000000000000000", 10)
	require.True(t, ok)
	genesis := &types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			bankAddr: {Balance: bankFunds},
			contract: {Code: code, Balance: big.NewInt(0)},
		},
	}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(genesis),
		execmoduletester.WithKey(bankKey),
	)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	generated, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		for range 2 {
			txn, signErr := types.SignTx(&types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    b.TxNonce(bankAddr),
					GasLimit: 100000,
					To:       &contract,
					Value:    *uint256.NewInt(0),
					Data:     []byte{0x01},
				},
				GasPrice: *uint256.NewInt(1),
			}, *signer, bankKey)
			require.NoError(t, signErr)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))

	block := generated.Blocks[0]
	require.Greater(t, len(block.Transactions()), 1)
	require.Less(t, block.Time(), uint64(1000), "mined time must satisfy TIMESTAMP < 1000 so insert writes slot 0")

	api := newTraceApiForTest(m)
	engine := &blockHashRewardEngine{Engine: m.Engine, contract: accounts.InternAddress(contract)}
	api._engine = engine

	_, err = api.Block(t.Context(), rpc.BlockNumber(block.NumberU64()), &config.TraceConfig{
		BlockOverrides: &ethapi.BlockOverrides{Time: newUint64(12355)},
	})
	require.NoError(t, err)
	require.True(t, engine.called)
	require.Len(t, engine.result, 32)
	require.Equal(t, common.Hash{}, common.BytesToHash(engine.result),
		"reward must see empty storage when the override skips the conditional writes")
}
