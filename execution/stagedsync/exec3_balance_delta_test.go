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

package stagedsync

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

func balanceCreditFixture(t *testing.T, n int) *blockreplay.Fixture {
	t.Helper()
	fx := counterChainFixture(t, n)
	orig, err := fx.Block()
	require.NoError(t, err)
	code := []byte{0x00}
	account := fx.Accounts[counterAddr]
	account.CodeHash = crypto.Keccak256Hash(code)
	account.Balance = uint256.NewInt(100).Bytes32()
	fx.Accounts[counterAddr] = account
	fx.Code[counterAddr] = code
	txs := make([]types.Transaction, n)
	routerCode := program.New().Push0().Push0().Push0().Push0().Push(1).Push(counterAddr).Push(uint256.NewInt(10_000)).Op(vm.CALL, vm.POP, vm.STOP).Bytes()
	for i, old := range orig.Transactions() {
		router := common.BigToAddress(uint256.NewInt(uint64(0x6e0000 + i)).ToBig())
		routerAccount := account
		routerAccount.CodeHash = crypto.Keccak256Hash(routerCode)
		fx.Accounts[router] = routerAccount
		fx.Code[router] = routerCode
		prev := old.(*types.LegacyTx)
		tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &router, GasLimit: prev.GasLimit, V: prev.V, R: prev.R, S: prev.S}, GasPrice: prev.GasPrice}
		tx.SetSender(accounts.InternAddress(fx.Senders[i]))
		txs[i] = tx
	}
	rewriteFixtureBlock(t, fx, orig, txs, nil, func(i int) uint64 { return uint64(i+1) * 30319 })
	return fx
}

func rewriteFixtureBlock(t *testing.T, fx *blockreplay.Fixture, block *types.Block, txs []types.Transaction, coinbase *common.Address, cumGas func(i int) uint64) *types.Header {
	t.Helper()
	receipts := make([]*types.Receipt, len(txs))
	for i := range receipts {
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: cumGas(i)}
	}
	h := types.CopyHeader(block.HeaderNoCopy())
	h.GasUsed = cumGas(len(txs) - 1)
	if coinbase != nil {
		h.Coinbase = *coinbase
	}
	var buf bytes.Buffer
	require.NoError(t, types.NewBlock(h, txs, nil, receipts, block.Withdrawals(), nil).EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	return h
}

func counterBalanceIs(t *testing.T, want uint256.Int) func(*state.ReaderV3) {
	return func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, want, account.Balance)
	}
}

func TestParallelBalanceDeltaCredits(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	account := fx.Accounts[counterAddr]
	account.Nonce = 0
	fx.Accounts[counterAddr] = account
	c := countPool(t)
	err := runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *uint256.NewInt(100 + txs)))
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}

func TestParallelBalanceDeltaCreditsWrap(t *testing.T) {
	const txs = 3
	fx := balanceCreditFixture(t, txs)
	account := fx.Accounts[counterAddr]
	account.Balance = new(uint256.Int).SetAllOne().Bytes32()
	fx.Accounts[counterAddr] = account
	err := runPoolReplay(t, context.Background(), fx, "4", counterBalanceIs(t, *uint256.NewInt(txs - 1)))
	require.NoError(t, err)
}

type balanceDeltaFeeReader struct {
	state.StateReader
	burntAddress    accounts.Address
	beforeBurntRead func()
}

func (r balanceDeltaFeeReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr == r.burntAddress {
		r.beforeBurntRead()
	}
	return r.StateReader.ReadAccountData(addr)
}

func TestParallelBalanceDeltaFlagsEarlyReaders(t *testing.T) {
	coinbase := accounts.InternAddress(common.Address{0xcb})
	burntAddress := accounts.InternAddress(common.Address{0xfe})
	for name, recipient := range map[string]accounts.Address{
		"recipient": accounts.InternAddress(counterAddr),
		"coinbase":  coinbase,
	} {
		t.Run(name, func(t *testing.T) {
			be := newDetExecutor(t, 3)
			be.gasPool = new(protocol.GasPool).AddGas(50_000)
			config := chain.TestChainOsakaConfig
			result := (&testFinalizeScenario{
				coinbase:  coinbase,
				burntAddr: burntAddress,
				config:    config,
				header:    &types.Header{Number: *uint256.NewInt(1), Coinbase: coinbase.Value(), BaseFee: uint256.NewInt(1)},
				txs:       []types.Transaction{signSelfSendTx(t, 0, 0, 1, 21_000, config, 0)},
			}).buildExecResult()
			result.TxOut = &state.WriteSet{}
			result.DeferredCredits = map[accounts.Address]uint256.Int{recipient: *uint256.NewInt(1)}
			be.tasks[0] = result.TxTask
			be.finalizedResults[0] = result

			base := newMapStateReader()
			account := accounts.NewAccount()
			account.Balance.SetUint64(100)
			account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
			base.accounts[recipient] = &account
			ts := state.NewWithVersionMap(base, be.blockState.VersionMap)
			defer ts.Close()
			reader := be.tasks[2].Version()
			ts.WithTxContext(reader.BlockNum, reader.TxIndex)
			balance, err := ts.GetBalance(recipient)
			require.NoError(t, err)
			require.Equal(t, account.Balance, balance)
			be.blockIO.RecordReads(reader, ts.Reads())
			be.indexReads(2, ts.Reads())
			require.True(t, be.validateNow(reader.TxIndex))
			markValidated(be, 2)
			markValidated(be, 0)

			var flaggedBeforeFees bool
			var stateReader state.StateReader = balanceDeltaFeeReader{
				StateReader:     base,
				burntAddress:    burntAddress,
				beforeBurntRead: func() { flaggedBeforeFees = be.revalidate[2] },
			}
			blockResult, err := be.advanceCoinbaseAndFinalize(&parallelExecutor{}, nil, &stateReader)
			require.NoError(t, err)
			require.Nil(t, blockResult)
			require.False(t, be.validateNow(reader.TxIndex))
			require.True(t, flaggedBeforeFees, "publishing the credit must flag the reader before fee writes")
		})
	}
}

func TestParallelBalanceDeltaCoinbaseCredit(t *testing.T) {
	for _, eoa := range []bool{false, true} {
		t.Run(fmt.Sprintf("eoa=%v", eoa), func(t *testing.T) {
			const txs = 20
			fx := balanceCreditFixture(t, txs)
			if eoa {
				account := fx.Accounts[counterAddr]
				account.CodeHash = crypto.Keccak256Hash(nil)
				fx.Accounts[counterAddr] = account
				delete(fx.Code, counterAddr)
			}
			block, err := fx.Block()
			require.NoError(t, err)
			h := rewriteFixtureBlock(t, fx, block, block.Transactions(), &counterAddr, func(i int) uint64 { return uint64(i+1) * 27819 })
			want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(txs*27819))
			want.Add(want, uint256.NewInt(100+txs))
			c := countPool(t)
			err = runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *want))
			require.NoError(t, err)
			require.Equal(t, 1, c.runs(), "maximum runs per transaction")
		})
	}
}

func TestParallelBalanceDeltaCoinbaseAfterFee(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	block, err := fx.Block()
	require.NoError(t, err)
	firstRouter := *block.Transactions()[0].GetTo()
	account := fx.Accounts[firstRouter]
	account.CodeHash = crypto.Keccak256Hash([]byte{0x00})
	fx.Accounts[firstRouter] = account
	fx.Code[firstRouter] = []byte{0x00}
	h := rewriteFixtureBlock(t, fx, block, block.Transactions(), &counterAddr, func(i int) uint64 { return uint64(21000 + i*27819) })
	want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(h.GasUsed))
	want.Add(want, uint256.NewInt(100+txs-1))
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *want))
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}

func TestParallelBalanceDeltaAbsentCreditReruns(t *testing.T) {
	coinbase := accounts.InternAddress(common.Address{0xcb})
	absent := accounts.InternAddress(common.Address{0xab})
	be := newDetExecutor(t, 1)
	be.gasPool = new(protocol.GasPool).AddGas(50_000)
	config := chain.TestChainOsakaConfig
	result := (&testFinalizeScenario{
		coinbase: coinbase,
		config:   config,
		header:   &types.Header{Number: *uint256.NewInt(1), Coinbase: coinbase.Value(), BaseFee: uint256.NewInt(1)},
		txs:      []types.Transaction{signSelfSendTx(t, 0, 0, 1, 21_000, config, 0)},
	}).buildExecResult()
	result.TxOut = &state.WriteSet{}
	result.DeferredCredits = map[accounts.Address]uint256.Int{absent: *uint256.NewInt(1)}
	be.tasks[0] = result.TxTask
	be.finalizedResults[0] = result
	markValidated(be, 0)

	var stateReader state.StateReader = newMapStateReader()
	blockResult, err := be.advanceCoinbaseAndFinalize(&parallelExecutor{}, nil, &stateReader)
	require.NoError(t, err)
	require.Nil(t, blockResult)
	require.NotContains(t, be.validateTasks.completeList(), 0, "the tx runs again")
	require.True(t, be.noDeferredCredits[0].Load(), "the next run does not defer credits")
}

func TestParallelBalanceDeltaRerunReadsNoDeferredCredits(t *testing.T) {
	pe, be := newPoolUnit(t, 3)
	pt := newPoolUnitTask(be, 1)
	require.True(t, pt.bumpInc(pe.pool))
	require.False(t, pt.tv.NoDeferredCredits)
	be.noDeferredCredits[1].Store(true)
	require.True(t, pt.bumpInc(pe.pool))
	require.True(t, pt.tv.NoDeferredCredits, "a re-run after a rejected credit does not defer credits")
}

func TestParallelBalanceDeltaFinalizeKeepsStorageAfterSpeculativeDestruct(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc0de"))
	coinbase := senderIsCoinbaseKey.address
	sender := accounts.InternAddress(common.HexToAddress("0x01"))
	slot := accounts.InternKey(common.HexToHash("0x01"))
	account := accounts.NewAccount()
	account.Balance.SetUint64(100)
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))

	be := newDetExecutor(t, 4)
	be.gasPool = new(protocol.GasPool).AddGas(1_000_000)
	be.coinbaseFlushedUpTo = 2
	base := newMapStateReader()
	base.accounts[addr] = &account
	base.accounts[coinbase] = &account
	base.code[addr] = []byte{0x00}
	ts := state.NewWithVersionMap(base, be.blockState.VersionMap)
	defer ts.Close()
	ts.WithTxContext(1, 3)
	ts.EnableDeferredCredits(sender, coinbase)
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	_, err := ts.ResolveCode(addr, true)
	require.NoError(t, err)
	require.NoError(t, ts.SetState(addr, slot, *uint256.NewInt(9)))

	predecessor := &state.WriteSet{}
	predecessor.SetEmptyRemoval(addr, state.Version{TxIndex: 1})
	be.blockState.FlushWrites(predecessor, false)
	writes, err := ts.FinalizedWrites(&chain.Rules{IsSpuriousDragon: true, IsBerlin: true, IsLondon: true})
	require.NoError(t, err)
	credits := ts.DeferredCredits()
	be.blockState.VersionMap.DropWrite(addr, state.SelfDestructPath, accounts.NilKey, state.Version{TxIndex: 1})
	be.blockState.VersionMap.DropWrite(addr, state.BalancePath, accounts.NilKey, state.Version{TxIndex: 1})

	tx := signSelfSendTx(t, 0, 0, 1, 21_000, chain.TestChainBerlinConfig, 0)
	txs := make(types.Transactions, 4)
	txs[3] = tx
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: coinbase.Value(), GasLimit: 1_000_000}
	result := (&testFinalizeScenario{
		coinbase: coinbase,
		config:   chain.TestChainBerlinConfig,
		header:   header,
		txs:      txs,
	}).buildExecResult()
	result.TxTask.TxIndex = 3
	result.TxTask.TxNum = 4
	result.TxOut = writes
	result.DeferredCredits = credits
	be.tasks[3] = result.TxTask
	be.finalizedResults[2] = &execResult{TxResult: &exec.TxResult{Receipt: &types.Receipt{}}}
	be.finalizedResults[3] = result
	be.blockIO.RecordWrites(result.TxTask.Version(), result.TxOut)
	be.blockState.FlushWrites(result.TxOut, false)
	for i := range 4 {
		markValidated(be, i)
	}

	var stateReader state.StateReader = base
	blockResult, err := be.advanceCoinbaseAndFinalize(&parallelExecutor{}, nil, &stateReader)
	require.NoError(t, err)
	require.Nil(t, blockResult)

	balance, ok := result.TxOut.GetBalance(addr)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(107), balance.Val)
	_, hasSelfDestruct := result.TxOut.GetSelfDestruct(addr)
	require.False(t, hasSelfDestruct)
	_, hasStorage := result.TxOut.GetStorage(addr, slot)
	require.True(t, hasStorage)
}

func TestApplyDeferredCreditsLeavesReadsUntouchedOnRetry(t *testing.T) {
	coinbase := accounts.InternAddress(common.Address{0xcb})
	recipient := accounts.InternAddress(common.Address{0xc4})
	second := accounts.InternAddress(common.Address{0xc5})
	sender := senderIsCoinbaseKey.address
	config := chain.TestChainOsakaConfig
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: coinbase.Value(), BaseFee: uint256.NewInt(1)}
	to := common.HexToAddress("0xdd")
	signer := types.MakeSigner(config, 1, 0)
	tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}
	signed, err := types.SignTx(tx, *signer, senderIsCoinbaseKey.key)
	require.NoError(t, err)

	recipientAcc := accounts.NewAccount()
	recipientAcc.Balance.SetUint64(100)
	secondAcc := accounts.NewAccount()
	secondAcc.Balance.SetUint64(200)
	senderAcc := accounts.NewAccount()
	senderAcc.Balance.SetUint64(1_000_000)

	// The recorded read set already holds a balance read, so a shallow copy of it
	// shares the balance map.
	run := func(t *testing.T, acceptSender bool, credits map[accounts.Address]uint256.Int, readBalances ...accounts.Address) (*parallelExecutor, *blockExecutor, *execResult) {
		t.Helper()
		be := newDetExecutor(t, 1)
		be.gasPool = new(protocol.GasPool).AddGas(50_000)
		result := (&testFinalizeScenario{
			coinbase: coinbase,
			config:   config,
			header:   header,
			txs:      []types.Transaction{signed},
		}).buildExecResult()
		result.TxOut = &state.WriteSet{}
		result.DeferredCredits = credits
		be.tasks[0] = result.TxTask
		be.finalizedResults[0] = result

		existing := state.ReadSet{}
		existing.SetBalance(sender, state.VersionedRead[uint256.Int]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: *uint256.NewInt(5)})
		for _, addr := range readBalances {
			existing.SetBalance(addr, state.VersionedRead[uint256.Int]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: *uint256.NewInt(200)})
		}
		be.blockIO.RecordReads(result.TxTask.Version(), existing)
		markValidated(be, 0)

		base := newMapStateReader()
		base.accounts[recipient] = &recipientAcc
		base.accounts[second] = &secondAcc
		if acceptSender {
			base.accounts[sender] = &senderAcc
		}
		var stateReader state.StateReader = base
		pe := &parallelExecutor{}
		blockResult, err := be.advanceCoinbaseAndFinalize(pe, nil, &stateReader)
		require.NoError(t, err)
		require.Nil(t, blockResult)
		return pe, be, result
	}
	one := map[accounts.Address]uint256.Int{recipient: *uint256.NewInt(1)}
	two := map[accounts.Address]uint256.Int{recipient: *uint256.NewInt(1), second: *uint256.NewInt(2)}

	t.Run("sender rejected", func(t *testing.T) {
		_, be, _ := run(t, false, one)
		require.NotContains(t, be.validateTasks.completeList(), 0, "the tx runs again")
		require.False(t, be.noDeferredCredits[0].Load())
		reads := be.blockIO.ReadSet(0)
		require.Equal(t, 1, reads.Len(), "the rejected attempt keeps exactly its recorded reads")
		_, read := reads.GetBalance(recipient)
		require.False(t, read, "an unapplied credit must not leak its balance read")
	})

	t.Run("sender accepted", func(t *testing.T) {
		_, be, result := run(t, true, two)
		write, ok := result.TxOut.GetBalance(recipient)
		require.True(t, ok)
		require.Equal(t, *uint256.NewInt(101), write.Val)
		write, ok = result.TxOut.GetBalance(second)
		require.True(t, ok)
		require.Equal(t, *uint256.NewInt(202), write.Val)
		reads := be.blockIO.ReadSet(0)
		for _, addr := range []accounts.Address{recipient, second} {
			_, read := reads.GetBalance(addr)
			require.False(t, read, "a credit is applied after the last validation, so its read stays out of the read set")
		}
	})

	t.Run("recipient read by a reverted call", func(t *testing.T) {
		_, be, result := run(t, true, two, second)
		write, ok := result.TxOut.GetBalance(second)
		require.True(t, ok)
		require.Equal(t, *uint256.NewInt(202), write.Val)
		reads := be.blockIO.ReadSet(0)
		read, ok := reads.GetBalance(second)
		require.True(t, ok, "finalization keeps the recorded balance read")
		require.Equal(t, *uint256.NewInt(200), read.Val)
		_, freshRead := reads.GetBalance(recipient)
		require.False(t, freshRead, "the fresh recipient's credit read stays out of the read set")
		require.Equal(t, int64(3), be.blockIO.ReadCount())
	})
}

func TestParallelBalanceDeltaTopLevelCredit(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	block, err := fx.Block()
	require.NoError(t, err)
	code := program.New().Push(0).Op(vm.POP, vm.STOP).Bytes()
	account := fx.Accounts[counterAddr]
	account.CodeHash = crypto.Keccak256Hash(code)
	fx.Accounts[counterAddr] = account
	fx.Code[counterAddr] = code
	transactions := make([]types.Transaction, txs)
	for i, original := range block.Transactions() {
		prev := original.(*types.LegacyTx)
		tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &counterAddr, Value: *uint256.NewInt(1), GasLimit: prev.GasLimit, V: prev.V, R: prev.R, S: prev.S}, GasPrice: prev.GasPrice}
		tx.SetSender(accounts.InternAddress(fx.Senders[i]))
		transactions[i] = tx
	}
	header := rewriteFixtureBlock(t, fx, block, transactions, nil, func(i int) uint64 { return uint64(i+1) * 21005 })

	config := chainspec.Mainnet.Config
	blockContext := protocol.NewEVMBlockContext(header, nil, nil, accounts.InternAddress(header.Coinbase), config)
	ts := state.AcquireExec(blockreplay.NewInMemReader(fx), nil, header.Number.Uint64(), 0)
	defer state.ReleaseExec(ts)
	evm := vm.NewEVM(blockContext, evmtypes.TxContext{}, ts, config, vm.Config{})
	task := &exec.TxTask{BlockContext: &exec.BlockContext{Header: header, Config: config, Txs: transactions, EvmBlockContext: blockContext, BlockState: ts.BlockState()}}
	require.NoError(t, task.Reset(evm, ts))
	result := task.Execute(evm, nil, nil, ts, config, nil, datadir.Dirs{})
	require.NoError(t, result.Err)
	require.False(t, result.ExecutionResult.Failed())
	recipient := accounts.InternAddress(counterAddr)
	require.Equal(t, map[accounts.Address]uint256.Int{recipient: *uint256.NewInt(1)}, result.DeferredCredits)
	_, wroteBalance := result.TxOut.GetBalance(recipient)
	require.False(t, wroteBalance)

	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *uint256.NewInt(100 + txs)))
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}

func TestApplyDeferredCreditKeepsPreCreationAbsence(t *testing.T) {
	addr := accounts.InternAddress(common.Address{0xc4})
	vm := state.NewVersionMap(nil)
	created := accounts.NewAccount()
	created.Balance.SetUint64(5)
	created.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))
	vm.WriteAddress(addr, state.Version{TxIndex: 0}, &created, true)

	credits := map[accounts.Address]uint256.Int{addr: *uint256.NewInt(1)}
	writes, err := applyDeferredCredits(credits, state.Version{TxIndex: 1}, vm, newMapStateReader())
	require.NoError(t, err)
	balance, ok := writes.GetBalance(addr)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(6), balance.Val)

	before, err := state.NewVersionedStateReader(0, state.ReadSet{}, vm, newMapStateReader()).ReadAccountData(addr)
	require.NoError(t, err)
	require.Nil(t, before, "a view before the creating tx must not see the account")
}

func TestFeePathLeavesWorkerWritesUnchanged(t *testing.T) {
	coinbase := accounts.InternAddress(common.Address{0xcb})
	recipient := accounts.InternAddress(common.Address{0xc0})
	to, config := recipient.Value(), chain.TestChainOsakaConfig
	txn, err := types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{To: &to, GasLimit: 21_000}, GasPrice: *uint256.NewInt(2)}, *types.MakeSigner(config, 1, 0), senderIsCoinbaseKey.key)
	require.NoError(t, err)
	result := (&testFinalizeScenario{
		coinbase:  coinbase,
		config:    config,
		feeTipped: *uint256.NewInt(21_000),
		header:    &types.Header{Number: *uint256.NewInt(1), Coinbase: coinbase.Value(), BaseFee: uint256.NewInt(1)},
		txs:       []types.Transaction{txn},
	}).buildExecResult()
	require.True(t, result.TxTask.ChargesSenderAtValidation(0))
	version := result.TxTask.Version()
	reader := newMapStateReader()
	reader.accounts[senderIsCoinbaseKey.address] = fMakeAccount(1_000_000, 0)
	reader.accounts[recipient] = &accounts.Account{Balance: *uint256.NewInt(100), CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0x00}))}
	slot := accounts.InternKey(common.Hash{1})
	worker := &state.WriteSet{}
	worker.SetAddress(recipient, &state.VersionedWrite[*accounts.Account]{WriteHeader: state.WriteHeader{Address: recipient, Path: state.AddressPath, Version: version}, Val: reader.accounts[recipient]})
	worker.SetStorage(recipient, slot, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: recipient, Path: state.StoragePath, Key: slot, Version: version}, Val: *uint256.NewInt(7)})
	result.TxOut, result.DeferredCredits = worker, map[accounts.Address]uint256.Int{recipient: *uint256.NewInt(1)}
	be := newDetExecutor(t, 1)
	be.gasPool = new(protocol.GasPool).AddGas(50_000)
	be.tasks[0], be.finalizedResults[0] = result.TxTask, result
	be.blockIO.RecordWrites(version, worker)
	be.blockState.FlushWrites(worker, false)
	markValidated(be, 0)
	want := worker.Snapshot()

	var stateReader state.StateReader = reader
	blockResult, err := be.advanceCoinbaseAndFinalize(&parallelExecutor{}, nil, &stateReader)
	require.NoError(t, err)
	require.Nil(t, blockResult)
	recorded := be.blockIO.WriteSet(0)
	for _, addr := range []accounts.Address{coinbase, recipient, senderIsCoinbaseKey.address} {
		_, ok := recorded.GetBalance(addr)
		require.True(t, ok, "the recorded set holds the tip, the credit and the charge")
	}
	require.Equal(t, want, worker.Snapshot())
}
