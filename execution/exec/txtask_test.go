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

package exec

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// TestAwaitDrainExitsOnContextCancel reproduces the infinite-loop described in
// https://github.com/erigontech/erigon/issues/18252.
//
// Scenario: a map worker crashes after some results have already been moved from
// the resultCh into the heap (e.g. txnums 5..N), but the result the reduce is
// waiting for (txnum 0) was never produced.  The map goroutine calls
// out.Close(), which nils resultCh (because the channel is empty at that
// moment), and the errgroup cancels the shared context.
//
// Before the fix, AwaitDrain took the "resultCh == nil" fast-path and returned
// (false, nil) without ever inspecting ctx, so the reduce loop never terminated.
func TestAwaitDrainExitsOnContextCancel(t *testing.T) {
	q := NewResultsQueue(10, 10)

	// Simulate a worker that produced txnum=5 but the worker responsible for
	// txnum=0 already panicked without producing a result.
	bgCtx := context.Background()
	err := q.Add(bgCtx, &TxResult{TxTask: &TxTask{TxNum: 5}})
	require.NoError(t, err)

	// Let AwaitDrain move the item from the channel into the heap.
	_, err = q.AwaitDrain(bgCtx, 50*time.Millisecond)
	require.NoError(t, err)
	// resultCh is now empty (all items are in the heap).

	// Simulate the map goroutine calling out.Close() after crashing.
	// Because resultCh is empty, Close() closes and nils the channel immediately.
	q.Close()

	// Simulate the errgroup cancelling the context because the map goroutine
	// returned an error.
	cancelCtx, cancel := context.WithCancel(bgCtx)
	cancel()

	// The reduce loop must exit promptly; without the fix it spins forever.
	done := make(chan error, 1)
	go func() {
		for {
			closed, err := q.AwaitDrain(cancelCtx, 10*time.Millisecond)
			if err != nil {
				done <- err
				return
			}
			if closed {
				done <- nil
				return
			}
			// Simulate processResults making no progress (txnum 0 missing).
		}
	}()

	select {
	case err := <-done:
		require.Error(t, err, "reduce loop must exit with an error when ctx is cancelled")
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("AwaitDrain did not respect context cancellation – infinite loop detected (issue #18252)")
	}
}

// TestCreateReceiptTxIndex verifies the invariant that CreateReceipt assigns the local
// block transaction index parameter directly to the receipt's TransactionIndex, preventing
// regressions where the global TxNum is leaked into the receipt during partial block recovery.
func TestCreateReceiptTxIndex(t *testing.T) {
	t.Parallel()

	const (
		txIndex       = 196
		firstLogIndex = 7
	)
	const (
		txNum           uint64 = 3_548_828_125
		priorCumGasUsed uint64 = 47_198_456
		receiptGasUsed  uint64 = 21_000
		blockNumber     uint64 = 25_200_946
	)

	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	to := crypto.PubkeyToAddress(key.PublicKey)
	config := chain.TestChainBerlinConfig
	signer := types.MakeSigner(config, blockNumber, 0)
	signedTx, err := types.SignTx(&types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    0,
			To:       &to,
			Value:    *uint256.NewInt(0),
			GasLimit: receiptGasUsed,
		},
		GasPrice: *uint256.NewInt(1),
	}, *signer, key)
	require.NoError(t, err)

	txs := make(types.Transactions, txIndex+1)
	txs[txIndex] = signedTx
	txTask := &TxTask{
		BlockContext: &BlockContext{
			Header: &types.Header{Number: *uint256.NewInt(blockNumber)},
			Txs:    txs,
			Config: config,
		},
		TxNum:   txNum,
		TxIndex: txIndex,
	}
	result := &TxResult{
		TxTask: txTask,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: receiptGasUsed,
		},
		Logs: []*types.Log{{}},
	}

	receipt, err := result.CreateReceipt(txTask.TxIndex, priorCumGasUsed+result.ExecutionResult.ReceiptGasUsed, firstLogIndex)
	require.NoError(t, err)

	require.Equal(t, uint(txIndex), receipt.TransactionIndex)
	require.NotEqual(t, uint(txNum), receipt.TransactionIndex)
	require.Equal(t, signedTx.Hash(), receipt.TxHash)
	require.Equal(t, txTask.BlockHash(), receipt.BlockHash)
	require.Equal(t, priorCumGasUsed+receiptGasUsed, receipt.CumulativeGasUsed)
	require.Equal(t, receiptGasUsed, receipt.GasUsed)
	require.Equal(t, uint32(firstLogIndex), receipt.FirstLogIndexWithinBlock)
	require.Len(t, receipt.Logs, 1)
	require.Equal(t, hexutil.Uint(firstLogIndex), receipt.Logs[0].Index)
}

// logEmittingFinalizeEngine drives a fixed number of block-end system calls at
// one contract, each of which emits a log. failAt (1-based) makes Finalize fail
// right after that call.
type logEmittingFinalizeEngine struct {
	rules.Engine
	contract accounts.Address
	calls    int
	failAt   int
}

func (e *logEmittingFinalizeEngine) Finalize(config *chain.Config, header *types.Header, ts *state.TransactionState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chainReader rules.ChainReader,
	syscall rules.SystemCall, skipReceiptsEval bool, logger log.Logger,
) (types.FlatRequests, error) {
	for i := 1; i <= e.calls; i++ {
		if _, err := syscall(e.contract, nil); err != nil {
			return nil, err
		}
		if i == e.failAt {
			return nil, fmt.Errorf("finalize syscall %d failed", i)
		}
	}
	return nil, nil
}

// TestHistoricalBlockEndLogs pins the block-end log run of the historical
// tracer: the finalize system calls share one TransactionState and one txIndex,
// so the state holds their cumulative logs, and collecting per call counted the
// earlier ones again — k(k+1)/2 logs for k calls. A failed finalize attaches no
// logs at all, matching the serial and parallel paths.
func TestHistoricalBlockEndLogs(t *testing.T) {
	const syscalls = 3

	code := []byte{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.LOG0), byte(vm.STOP)}
	contract := common.HexToAddress("0x00000000000000000000000000000000000c0de0")

	for _, tc := range []struct {
		name     string
		failAt   int
		wantLogs int
	}{
		{name: "each syscall counted once", wantLogs: syscalls},
		{name: "failed syscall attaches nothing", failAt: 2, wantLogs: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
			require.NoError(t, db.UpdateTemporal(t.Context(), func(rwTx kv.TemporalRwTx) error {
				domains, err := execctx.NewSharedDomains(t.Context(), rwTx, logger)
				if err != nil {
					return err
				}
				defer domains.Close()
				acc := accounts.NewAccount()
				acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
				putter := domains.AsPutDel(rwTx)
				if err := putter.DomainPut(kv.CodeDomain, contract[:], code, 0, nil); err != nil {
					return err
				}
				if err := putter.DomainPut(kv.AccountsDomain, contract[:], accounts.SerialiseV3(&acc), 0, nil); err != nil {
					return err
				}
				return domains.Flush(t.Context(), rwTx)
			}))

			roTx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer roTx.Rollback()

			engine := &logEmittingFinalizeEngine{
				Engine:   ethash.NewFaker(),
				contract: accounts.InternAddress(contract),
				calls:    syscalls,
				failAt:   tc.failAt,
			}
			var completions int
			txTask := &TxTask{
				BlockContext: &BlockContext{
					Header: &types.Header{
						Number:   *uint256.NewInt(1),
						GasLimit: 10_000_000,
					},
					Config: chain.TestChainBerlinConfig,
					Engine: engine,
					Hooks: &tracing.Hooks{
						OnTxEndV2: func(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
							require.Nil(t, receipt)
							require.Zero(t, txnGasUsage)
							completions++
						},
					},
				},
				TxNum:   1,
				TxIndex: 0,
			}
			result := &TxResult{TxTask: txTask}

			rws := NewResultsQueue(1, 1)
			_, err = rws.Drain(t.Context(), result)
			require.NoError(t, err)

			p := &historicalResultProcessor{}
			cfg := &ExecArgs{ChainConfig: chain.TestChainBerlinConfig, Engine: engine}
			consumer := TraceConsumerFunc(func(*BlockResult, *TxResult, kv.TemporalTx) error { return nil })

			_, _, err = p.processResults(consumer, cfg, rws, txTask.TxNum, roTx, false, logger)
			require.NoError(t, err)
			require.Equal(t, 1, completions)

			if tc.failAt > 0 {
				require.Error(t, result.Err)
			} else {
				require.NoError(t, result.Err)
			}
			require.Len(t, result.Logs, tc.wantLogs)
		})
	}
}

// TestHistoricalBlockEndRewardSeesPreRewardState pins issue #26963: block-end
// Finalize must open history at the block-end txNum so an AuRa-style reward
// contract reads post-tx state, not the writes it made when the block was first
// executed.
func TestHistoricalBlockEndRewardSeesPreRewardState(t *testing.T) {
	// SLOAD(0); if zero → SSTORE(0,1) + LOG0; else stop.
	code := []byte{
		byte(vm.PUSH1), 0, byte(vm.SLOAD),
		byte(vm.PUSH1), 0, byte(vm.EQ),
		byte(vm.PUSH1), 10, byte(vm.JUMPI),
		byte(vm.STOP),
		byte(vm.JUMPDEST), // pc 10
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.LOG0),
		byte(vm.STOP),
	}
	contract := common.HexToAddress("0x00000000000000000000000000000000000c0de0")
	const blockEndTxNum uint64 = 1

	logger := log.New()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	require.NoError(t, db.UpdateTemporal(t.Context(), func(rwTx kv.TemporalRwTx) error {
		domains, err := execctx.NewSharedDomains(t.Context(), rwTx, logger)
		if err != nil {
			return err
		}
		defer domains.Close()
		acc := accounts.NewAccount()
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
		putter := domains.AsPutDel(rwTx)
		if err := putter.DomainPut(kv.CodeDomain, contract[:], code, 0, nil); err != nil {
			return err
		}
		if err := putter.DomainPut(kv.AccountsDomain, contract[:], accounts.SerialiseV3(&acc), 0, nil); err != nil {
			return err
		}
		// Prior execution of this block-end already wrote slot 0 = 1 at blockEndTxNum.
		var slot common.Hash
		slotKey := slices.Concat(contract[:], slot[:])
		if err := putter.DomainPut(kv.StorageDomain, slotKey, []byte{1}, blockEndTxNum, nil); err != nil {
			return err
		}
		return domains.Flush(t.Context(), rwTx)
	}))

	roTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()

	engine := &logEmittingFinalizeEngine{
		Engine:   ethash.NewFaker(),
		contract: accounts.InternAddress(contract),
		calls:    1,
	}
	txTask := &TxTask{
		BlockContext: &BlockContext{
			Header: &types.Header{
				Number:   *uint256.NewInt(1),
				GasLimit: 10_000_000,
			},
			Config: chain.TestChainBerlinConfig,
			Engine: engine,
		},
		TxNum:   blockEndTxNum,
		TxIndex: 0,
	}
	result := &TxResult{TxTask: txTask}

	rws := NewResultsQueue(1, 1)
	_, err = rws.Drain(t.Context(), result)
	require.NoError(t, err)

	p := &historicalResultProcessor{}
	cfg := &ExecArgs{ChainConfig: chain.TestChainBerlinConfig, Engine: engine}
	consumer := TraceConsumerFunc(func(*BlockResult, *TxResult, kv.TemporalTx) error { return nil })

	_, _, err = p.processResults(consumer, cfg, rws, txTask.TxNum, roTx, false, logger)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Len(t, result.Logs, 1, "reward call must see empty pre-reward slot and emit a change log")
}

// A value call is charged at validation like a zero-value call: its run does not debit
// the sender.
func TestChargesSenderAtValidationIncludesValueCall(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0xaa"))
	to := common.HexToAddress("0xbb")
	task := func(value uint64) *TxTask {
		txn := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, Value: *uint256.NewInt(value), GasLimit: 21000}, GasPrice: *uint256.NewInt(1)}
		txn.SetSender(sender)
		return &TxTask{BlockContext: &BlockContext{Header: &types.Header{}, Config: chain.TestChainBerlinConfig, Txs: types.Transactions{txn}}}
	}
	require.True(t, task(0).ChargesSenderAtValidation(0))
	require.True(t, task(1).ChargesSenderAtValidation(0))
}

// A signature the workers cannot recover makes the block invalid, not the node failed.
func TestTxSenderInvalidSignatureInvalidatesBlock(t *testing.T) {
	to := common.HexToAddress("0xbb")
	txn := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21000, V: *uint256.NewInt(27)}, GasPrice: *uint256.NewInt(1)}
	task := &TxTask{BlockContext: &BlockContext{Header: &types.Header{}, Config: chain.TestChainBerlinConfig, Txs: types.Transactions{txn}}}
	_, err := task.TxSender()
	require.ErrorIs(t, err, rules.ErrInvalidBlock)
}

// A bad signature must win over the tx's own validity checks, as it did when senders were recovered before execution.
func TestTxMessageReportsBadSignatureFirst(t *testing.T) {
	to := common.HexToAddress("0xbb")
	txn := &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &to, GasLimit: 21000, V: *uint256.NewInt(1)}, ChainID: *uint256.NewInt(1)}}
	task := &TxTask{BlockContext: &BlockContext{Header: &types.Header{BaseFee: uint256.NewInt(1)}, Config: chain.AllProtocolChanges, Txs: types.Transactions{txn}}}
	_, err := task.TxMessage()
	require.ErrorIs(t, err, rules.ErrInvalidBlock)
}

// A creation takes its address from the tx nonce, which validation checks against the
// sender's nonce, so a creation can run before its predecessor.
func TestChargesSenderAtValidationIncludesCreation(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0xaa"))
	task := func(value uint64) *TxTask {
		txn := &types.LegacyTx{CommonTx: types.CommonTx{Value: *uint256.NewInt(value), GasLimit: 100000}, GasPrice: *uint256.NewInt(1)}
		txn.SetSender(sender)
		return &TxTask{BlockContext: &BlockContext{Header: &types.Header{}, Config: chain.TestChainBerlinConfig, Txs: types.Transactions{txn}}}
	}
	require.True(t, task(0).ChargesSenderAtValidation(0))
	require.True(t, task(1).ChargesSenderAtValidation(0))
}

// failingAccountReader funds one address and, once armed, fails the base read of another,
// standing in for a transient domain read failure for a specific account.
type failingAccountReader struct {
	state.StateReader
	fundAddr accounts.Address
	failAddr accounts.Address
	armed    *bool
	err      error
}

func (r failingAccountReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	switch {
	case addr == r.failAddr && *r.armed:
		return nil, r.err
	case addr == r.fundAddr:
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(1_000_000_000_000_000_000)
		return &acc, nil
	}
	return r.StateReader.ReadAccountData(addr)
}

// A read failure while composing the write-set says nothing about the block, so it must
// stop the stage operationally rather than crash the node or condemn the block.
func TestExecuteReportsFailedWriteSetAsOperational(t *testing.T) {
	for _, txIndex := range []int{0, -1} {
		t.Run(fmt.Sprintf("txIndex=%d", txIndex), func(t *testing.T) {
			want := errors.New("disk error")
			config := chain.TestChainBerlinConfig
			sender := accounts.InternAddress(common.HexToAddress("0xaa"))
			to := common.HexToAddress("0xbb")
			slotOwner := accounts.InternAddress(common.HexToAddress("0xdd"))
			armed := false
			reader := failingAccountReader{state.NewNoopReader(), sender, slotOwner, &armed, want}
			versionMap := state.NewVersionMap(nil)
			ts := state.NewWithVersionMap(state.NewVersionedStateReader(0, state.ReadSet{}, versionMap, reader), versionMap)
			defer ts.Close()
			ts.WithTxContext(1, txIndex)

			// A storage-only write carries no balance, nonce or code hash, so only
			// FinalizedWrites reads the account, to decide EIP-161 removal; that base read fails.
			require.NoError(t, ts.SetState(slotOwner, accounts.InternKey(common.HexToHash("0x07")), *uint256.NewInt(9)))
			require.NoError(t, ts.StateReadError())
			armed = true

			engine := ethash.NewFaker()
			header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, Coinbase: common.HexToAddress("0xcc")}
			getHash := func(uint64) (common.Hash, error) { return common.Hash{}, nil }
			blockContext := protocol.NewEVMBlockContext(header, getHash, engine, accounts.InternAddress(header.Coinbase), config)
			evm := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, vm.Config{})

			txn := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21000}, GasPrice: *uint256.NewInt(1)}
			txn.SetSender(sender)
			task := &TxTask{BlockContext: &BlockContext{Header: header, Config: config, Txs: types.Transactions{txn}, EvmBlockContext: blockContext, BlockState: state.NewBlockState(nil)}, TxNum: 1, TxIndex: txIndex}
			result := task.Execute(evm, engine, nil, ts, config, nil, datadir.Dirs{})

			require.ErrorIs(t, result.Err, want)
			require.True(t, result.Operational)
			require.Nil(t, result.TxOut)
		})
	}
}

func TestCreateReceiptBlobGasUsed(t *testing.T) {
	t.Parallel()

	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	to := crypto.PubkeyToAddress(key.PublicKey)
	config := chain.TestChainOsakaConfig
	signer := types.MakeSigner(config, 1, 0)
	newDynamic := func() types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{To: &to, GasLimit: 21_000},
			ChainID:  *config.ChainID,
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(1),
		}
	}
	newBlob := func(hashes ...common.Hash) types.Transaction {
		return &types.BlobTx{DynamicFeeTransaction: newDynamic(), MaxFeePerBlobGas: *uint256.NewInt(1), BlobVersionedHashes: hashes}
	}
	dynamic := newDynamic()

	tests := []struct {
		name string
		tx   types.Transaction
	}{
		{"blob-2", newBlob(common.Hash{1, 1}, common.Hash{1, 2})},
		{"blob-1", newBlob(common.Hash{1, 1})},
		{"dynamic-fee", &dynamic},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			signedTx, err := types.SignTx(tc.tx, *signer, key)
			require.NoError(t, err)
			result := &TxResult{
				TxTask: &TxTask{
					BlockContext: &BlockContext{
						Header: &types.Header{Number: *uint256.NewInt(1)},
						Txs:    types.Transactions{signedTx},
						Config: config,
					},
				},
			}
			receipt, err := result.CreateReceipt(0, 21_000, 0)
			require.NoError(t, err)
			require.Equal(t, signedTx.GetBlobGas(), receipt.BlobGasUsed)
			if signedTx.Type() == types.BlobTxType {
				require.NotZero(t, receipt.BlobGasUsed)
			}
		})
	}
}

func TestTxTaskDeferredCreditsWithTracingHooks(t *testing.T) {
	engine := ethash.NewFaker()
	sender := accounts.InternAddress(common.HexToAddress("0xaa"))
	value := *uint256.NewInt(1)

	for _, tc := range []struct {
		name       string
		config     *chain.Config
		withHooks  bool
		noDeferral bool
		deferred   bool
	}{
		{"hooks=false", chain.TestChainBerlinConfig, false, false, true},
		{"hooks=true", chain.TestChainBerlinConfig, true, false, false},
		{"noDeferredCredits", chain.TestChainBerlinConfig, false, true, false},
		{"osaka", chain.TestChainOsakaConfig, false, false, true},
		{"amsterdam", chain.AllProtocolChanges, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config
			header := &types.Header{Number: *uint256.NewInt(1), Coinbase: common.HexToAddress("0xbb"), GasLimit: 30_000_000}
			if config.IsLondon(header.Number.Uint64()) {
				header.BaseFee = new(uint256.Int)
			}
			coinbase := accounts.InternAddress(header.Coinbase)
			blockContext := protocol.NewEVMBlockContext(header, nil, engine, coinbase, config)
			tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &header.Coinbase, Value: value, GasLimit: 21_000}}
			tx.SetSender(sender)
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			evm := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, vm.Config{})
			task := &TxTask{BlockContext: &BlockContext{Header: header, Config: config, Txs: types.Transactions{tx}, EvmBlockContext: blockContext, BlockState: ts.BlockState()}}
			task.NoDeferredCredits = tc.noDeferral
			var traced bool
			if tc.withHooks {
				task.Hooks = &tracing.Hooks{
					OnEnterV2: func(_ int, typ byte, from, to accounts.Address, _ bool, _ []byte, _ mdgas.MdGas, amount uint256.Int, _ []byte) {
						require.Equal(t, byte(vm.CALL), typ)
						require.Equal(t, sender, from)
						require.Equal(t, coinbase, to)
						require.Equal(t, value, amount)
						traced = true
					},
				}
			}
			require.NoError(t, task.Reset(evm, ts))
			recipient := accounts.NewAccount()
			recipient.Nonce = 1
			state.SeedOrigin(ts.VersionMap(), coinbase, &recipient)
			payer := accounts.NewAccount()
			payer.Balance = value
			state.SeedOrigin(ts.VersionMap(), sender, &payer)

			result := task.Execute(evm, engine, nil, ts, config, nil, datadir.Dirs{})
			require.NoError(t, result.Err)
			require.False(t, result.ExecutionResult.Failed())
			require.Equal(t, tc.withHooks, traced)
			if tc.deferred {
				require.Equal(t, map[accounts.Address]uint256.Int{coinbase: value}, result.DeferredCredits)
			} else {
				require.Empty(t, result.DeferredCredits)
				write, ok := result.TxOut.GetBalance(coinbase)
				require.True(t, ok)
				require.Equal(t, value, write.Val)
			}
		})
	}
}

func TestResetBlockStartHashReader(t *testing.T) {
	cfg := chain.TestChainBerlinConfig
	oldHash := common.HexToHash("0x1")
	want := common.HexToHash("0x2")
	evm := vm.NewEVM(evmtypes.BlockContext{GetHash: func(uint64) (common.Hash, error) { return oldHash, nil }}, evmtypes.TxContext{}, nil, cfg, vm.Config{})
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	task := &TxTask{BlockContext: &BlockContext{Header: &types.Header{Number: *uint256.NewInt(3)}, Config: cfg, EvmBlockContext: evmtypes.BlockContext{GetHash: func(uint64) (common.Hash, error) { return want, nil }}}, TxIndex: -1}
	require.NoError(t, task.Reset(evm, ts))
	got, err := evm.Context.GetHash(1)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

type historicalHashEngine struct {
	rules.Engine
	contract    accounts.Address
	want        common.Hash
	ignoreError bool
}

func (e *historicalHashEngine) check(syscall rules.SystemCall) error {
	got, err := syscall(e.contract, nil)
	if e.ignoreError {
		return nil
	}
	if err != nil {
		return err
	}
	if common.BytesToHash(got) != e.want {
		return fmt.Errorf("wrong hash: %x", got)
	}
	return nil
}

func (e *historicalHashEngine) Initialize(cfg *chain.Config, reader rules.ChainHeaderReader, header *types.Header, ts *state.TransactionState, syscall rules.SysCallCustom, logger log.Logger, tracer *tracing.Hooks) error {
	return e.check(func(addr accounts.Address, data []byte) ([]byte, error) {
		return syscall(addr, data, ts, header, false)
	})
}

func (e *historicalHashEngine) Finalize(cfg *chain.Config, header *types.Header, ts *state.TransactionState, uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, reader rules.ChainReader, syscall rules.SystemCall, skip bool, logger log.Logger) (types.FlatRequests, error) {
	return nil, e.check(syscall)
}

func TestHistoricalSystemCallUsesLocalReader(t *testing.T) {
	logger := log.New()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	contract := common.HexToAddress("0x000000000000000000000000000000000000c0de")
	code := []byte{byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)}
	ancestor := &types.Header{Number: *uint256.NewInt(1)}
	parent := &types.Header{Number: *uint256.NewInt(2), ParentHash: ancestor.Hash()}
	require.NoError(t, db.UpdateTemporal(t.Context(), func(tx kv.TemporalRwTx) error {
		domains, err := execctx.NewSharedDomains(t.Context(), tx, logger)
		if err != nil {
			return err
		}
		defer domains.Close()
		acc := accounts.NewAccount()
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
		putter := domains.AsPutDel(tx)
		if err := putter.DomainPut(kv.CodeDomain, contract[:], code, 0, nil); err != nil {
			return err
		}
		if err := putter.DomainPut(kv.AccountsDomain, contract[:], accounts.SerialiseV3(&acc), 0, nil); err != nil {
			return err
		}
		if err := rawdb.WriteHeader(tx, parent); err != nil {
			return err
		}
		return domains.Flush(t.Context(), tx)
	}))
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	engine := &historicalHashEngine{Engine: ethash.NewFaker(), contract: accounts.InternAddress(contract), want: ancestor.Hash()}
	cfg := &ExecArgs{ChainConfig: chain.TestChainBerlinConfig, Engine: engine}
	header := &types.Header{Number: *uint256.NewInt(3), ParentHash: parent.Hash(), GasLimit: 10_000_000}
	for _, tc := range []struct {
		name      string
		index     int
		nilEngine bool
		missing   bool
	}{
		{"initialize", -1, false, false},
		{"finalize", 0, false, false},
		{"finalize_nil_task_engine", 0, true, false},
		{"initialize_missing_ancestor", -1, false, true},
		{"finalize_missing_ancestor", 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine.ignoreError = tc.missing
			taskHeader := types.CopyHeader(header)
			if tc.missing {
				taskHeader.ParentHash = common.Hash{1}
			}
			task := &TxTask{
				BlockContext: &BlockContext{
					Header: taskHeader, Config: cfg.ChainConfig, Engine: engine,
					EvmBlockContext: evmtypes.BlockContext{BlockNumber: 3, GetHash: func(uint64) (common.Hash, error) { return common.Hash{}, errors.New("producer reader used") }},
				},
				TxNum: 1, TxIndex: tc.index,
			}
			if tc.nilEngine {
				task.Engine = nil
				task.EvmBlockContext.GetHash = func(uint64) (common.Hash, error) { return ancestor.Hash(), nil }
			}
			if tc.index == -1 {
				worker := NewHistoricalTraceWorker(t.Context(), nil, nil, nil, false, cfg, logger)
				worker.ResetTx(tx)
				result := worker.RunTxTask(task)
				if tc.missing {
					require.ErrorContains(t, result.Err, "header 2")
					return
				}
				require.NoError(t, result.Err)
				return
			}
			result := &TxResult{TxTask: task}
			queue := NewResultsQueue(1, 1)
			_, err := queue.Drain(t.Context(), result)
			require.NoError(t, err)
			processor := &historicalResultProcessor{}
			called := false
			consumer := TraceConsumerFunc(func(*BlockResult, *TxResult, kv.TemporalTx) error { called = true; return nil })
			require.NotPanics(t, func() { _, _, err = processor.processResults(consumer, cfg, queue, task.TxNum, tx, false, logger) })
			if tc.missing {
				require.ErrorContains(t, err, "header 2")
				require.False(t, called)
				require.False(t, processor.blockResult.Complete)
				return
			}
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestTasksOfOneBlockReadRulesConcurrently(t *testing.T) {
	bc := &BlockContext{Header: &types.Header{}, Config: chain.TestChainBerlinConfig}
	tasks := []*TxTask{bc.NewTask(1, 0), bc.NewTask(2, 1)}
	rules := make([]*chain.Rules, len(tasks))
	var wg sync.WaitGroup
	for i, task := range tasks {
		wg.Go(func() { rules[i] = task.Rules() })
	}
	wg.Wait()
	for _, r := range rules {
		require.True(t, r.IsBerlin)
	}
}

func TestHistoricalTraceFailsOnReadError(t *testing.T) {
	logger := log.New()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	cfg := &ExecArgs{ChainConfig: chain.TestChainBerlinConfig, Engine: ethash.NewFaker()}
	header := &types.Header{Number: *uint256.NewInt(3), GasLimit: 10_000_000}
	for _, want := range []error{nil, errors.New("header read failed")} {
		txn := types.NewContractCreation(0, uint256.NewInt(0), 100_000, uint256.NewInt(0), []byte{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)})
		txn.SetSender(accounts.InternAddress(common.HexToAddress("0xaa")))
		getHash := func(uint64) (common.Hash, error) { return common.Hash{}, want }
		task := &TxTask{BlockContext: &BlockContext{
			Header: header, Config: cfg.ChainConfig, Engine: cfg.Engine, Txs: types.Transactions{txn},
			EvmBlockContext: protocol.NewEVMBlockContext(header, getHash, cfg.Engine, accounts.NilAddress, cfg.ChainConfig),
		}, TxNum: 1, TxIndex: 0}
		worker := NewHistoricalTraceWorker(t.Context(), nil, nil, nil, false, cfg, logger)
		worker.ResetTx(tx)
		require.ErrorIs(t, worker.RunTxTask(task).Err, want)
	}
}

func TestTxMessageWaitsForTheBlockRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		to := common.HexToAddress("0xbb")
		unrecoverable := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21000, V: *uint256.NewInt(27)}, GasPrice: *uint256.NewInt(1)}
		r := newSendersRecovery(1)
		task := &TxTask{BlockContext: &BlockContext{Header: &types.Header{}, Config: chain.TestChainBerlinConfig, Txs: types.Transactions{unrecoverable}, Senders: r}}
		type result struct {
			msg *types.Message
			err error
		}
		done := make(chan result, 1)
		go func() {
			msg, err := task.TxMessage()
			done <- result{msg, err}
		}()
		synctest.Wait()
		require.Empty(t, done, "the task starts before the recovery of its tx ends")

		sender := accounts.InternAddress(common.Address{0xaa})
		r.recovered(types.Transactions{unrecoverable}, 0, sender)
		res := <-done
		require.NoError(t, res.err)
		require.Equal(t, sender, res.msg.From(), "the task takes the recovered sender instead of recovering the signature again")
	})
}
