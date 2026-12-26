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

package protocol

import (
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// A system call runs in the block's environment: only the caller is SYSTEM_ADDRESS, COINBASE stays the fee recipient.
func TestSysCallContractSeesBlockCoinbase(t *testing.T) {
	t.Parallel()
	// COINBASE PUSH0 SSTORE STOP
	code := []byte{0x41, 0x5f, 0x55, 0x00}
	contract := accounts.InternAddress(common.HexToAddress("0x00000961Ef480Eb55e80D19ad83579A64c007002"))
	coinbase := common.HexToAddress("0x0000000000000000000000000000000000C0FFEE")
	header := &types.Header{
		Number:     *uint256.NewInt(25604144),
		Time:       1755000000,
		Difficulty: uint256.Int{},
		BaseFee:    uint256.NewInt(7),
		Coinbase:   coinbase,
	}
	ts := state.New(state.NewNoopReader())
	require.NoError(t, ts.CreateAccount(contract, false))
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))

	_, err := SysCallContract(contract, nil, chainspec.Mainnet.Config, ts, header, ethash.NewFaker(), false, vm.Config{}, nil)
	require.NoError(t, err)

	got, err := ts.GetState(contract, accounts.ZeroKey)
	require.NoError(t, err)
	var want uint256.Int
	want.SetBytes(coinbase[:])
	require.Equal(t, want.Hex(), got.Hex())
}

// A system call on a worker's EVM records nothing into a transaction's trace sets,
// whether the sets were handed over or are still being recorded.
func TestSysCallDoesNotRecordTraceAddresses(t *testing.T) {
	t.Parallel()
	contract := accounts.InternAddress(common.HexToAddress("0x00000961Ef480Eb55e80D19ad83579A64c007002"))
	header := &types.Header{Number: *uint256.NewInt(25604144), Time: 1755000000, BaseFee: uint256.NewInt(7)}
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.CreateAccount(contract, false))
	require.NoError(t, ts.SetCode(contract, []byte{0x00}, tracing.CodeChangeUnspecified))
	config := chainspec.Mainnet.Config
	evm := vm.NewEVM(NewEVMBlockContext(header, nil, ethash.NewFaker(), accounts.NilAddress, config), evmtypes.TxContext{}, ts, config, vm.Config{})
	sysCall := func() {
		_, err := SysCallContractWithEVM(evm, contract, nil, config, ts, header, ethash.NewFaker(), false, evm.Config(), nil)
		require.NoError(t, err)
	}

	evm.RecordTraceAddresses()
	evm.TraceFrame(accounts.InternAddress(common.Address{1}), accounts.InternAddress(common.Address{2}))
	froms, tos := evm.TakeTraceAddresses()
	sysCall()
	require.Len(t, froms, 1)
	require.Len(t, tos, 1)

	evm.RecordTraceAddresses()
	sysCall()
	froms, tos = evm.TakeTraceAddresses()
	require.Nil(t, froms)
	require.Nil(t, tos)
}

func TestGetHashFnWithoutHeaderReader(t *testing.T) {
	parent := common.HexToHash("0x1234")
	getHash := GetHashFn(&types.Header{Number: *uint256.NewInt(3), ParentHash: parent}, nil)
	got, err := getHash(2)
	require.NoError(t, err)
	require.Equal(t, parent, got)
	got, err = getHash(3)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, got)
	_, err = getHash(1)
	require.ErrorContains(t, err, "header reader unavailable for block 1")
}

func TestSysCallContractBlockHash(t *testing.T) {
	contract := params.WithdrawalRequestAddress
	code := []byte{byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	want := common.HexToHash("0x1234")
	parent := &types.Header{Number: *uint256.NewInt(2), ParentHash: want}
	header := &types.Header{Number: *uint256.NewInt(3), ParentHash: parent.Hash()}
	getHash := GetHashFn(header, func(hash common.Hash, number uint64) (*types.Header, error) {
		require.Equal(t, parent.Hash(), hash)
		require.Equal(t, uint64(2), number)
		return parent, nil
	})
	_, err := SysCallContract(contract, nil, chain.TestChainBerlinConfig, ts, header, ethash.NewFaker(), false, vm.Config{}, getHash)
	require.NoError(t, err)
	got, err := ts.GetState(contract, accounts.ZeroKey)
	require.NoError(t, err)
	require.Equal(t, want.U256(), got)
}

func TestSysCallContractStartsWithEmptyTransientStorage(t *testing.T) {
	t.Parallel()
	// SSTORE(3, TLOAD(1)); TSTORE(1, 1)
	code := []byte{
		byte(vm.PUSH1), 1, byte(vm.TLOAD), byte(vm.PUSH1), 3, byte(vm.SSTORE),
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 1, byte(vm.TSTORE), byte(vm.STOP),
	}
	contract := params.WithdrawalRequestAddress
	header := &types.Header{
		Number:     *uint256.NewInt(25604144),
		Time:       1755000000,
		Difficulty: uint256.Int{},
		BaseFee:    uint256.NewInt(7),
	}
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))

	for range 2 {
		_, err := SysCallContract(contract, nil, chainspec.Mainnet.Config, ts, header, ethash.NewFaker(), false, vm.Config{}, nil)
		require.NoError(t, err)
	}

	got, err := ts.GetState(contract, accounts.InternKey(common.Hash{31: 3}))
	require.NoError(t, err)
	require.True(t, got.IsZero(), "second system call read transient storage of the first: %s", got.Hex())
}

func TestConstSysCallKeepsCallerTransientStorage(t *testing.T) {
	t.Parallel()
	// RETURN(TLOAD(1))
	code := []byte{
		byte(vm.PUSH1), 1, byte(vm.TLOAD), byte(vm.PUSH1), 0, byte(vm.MSTORE),
		byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	contract := params.WithdrawalRequestAddress
	header := &types.Header{
		Number:     *uint256.NewInt(25604144),
		Time:       1755000000,
		Difficulty: uint256.Int{},
		BaseFee:    uint256.NewInt(7),
	}
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	require.NoError(t, ts.SetCode(contract, code, tracing.CodeChangeUnspecified))
	key := state.TransientKey(*uint256.NewInt(1))
	ts.SetTransientState(contract, &key, uint256.NewInt(7))

	ret, err := SysCallContract(contract, nil, chainspec.Mainnet.Config, ts, header, ethash.NewFaker(), true, vm.Config{}, nil)
	require.NoError(t, err)

	require.True(t, new(uint256.Int).SetBytes(ret).IsZero(), "const system call read the caller's transient storage")
	got := ts.GetTransientState(contract, &key)
	require.Equal(t, uint64(7), got.Uint64(), "const system call changed the caller's transient storage")
}

// Stateless execution rejects an invalid tx and goes on, but a panic inside execution is a
// failure of the run, not a verdict on the tx.
func TestExecuteBlockEphemerallyStatelessFailsOnExecPanic(t *testing.T) {
	t.Parallel()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	cfg := chain.TestChainBerlinConfig
	txn, err := types.SignTx(types.NewTransaction(0, common.HexToAddress("0xc0ffee"), uint256.NewInt(1), 21_000, uint256.NewInt(1), nil), *types.LatestSignerForChainID(cfg.ChainID), key)
	require.NoError(t, err)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}
	block := types.NewBlock(header, []types.Transaction{txn}, nil, nil, nil, nil)

	res, err := ExecuteBlockEphemerally(cfg, &vm.Config{StatelessExec: true}, nil, ethash.NewFaker(), block,
		&panicOnceReader{NoopReader: state.NewNoopReader()}, state.NewNoopWriter(), nil, nil, log.New())
	require.ErrorIs(t, err, ErrExecPanic)
	require.Nil(t, res)
}

// panicOnceReader panics on the first account read only, so a run that wrongly
// survives the panic reaches the assertions instead of panicking again in finalize.
type panicOnceReader struct {
	*state.NoopReader
	panicked bool
}

func (r *panicOnceReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if !r.panicked {
		r.panicked = true
		panic("injected exec panic")
	}
	return r.NoopReader.ReadAccountData(addr)
}

func TestExecuteBlockEphemerallyHashesFinalizeLogs(t *testing.T) {
	t.Parallel()
	finalizeLog := &types.Log{Address: common.HexToAddress("0xfeed"), Topics: []common.Hash{common.HexToHash("0x01")}, Data: []byte{1}}
	engine := &logOnFinalizeEngine{FakeEthash: ethash.NewFaker(), log: finalizeLog}
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}, nil, nil, nil, nil, nil)

	res, err := ExecuteBlockEphemerally(chain.TestChainBerlinConfig, &vm.Config{}, nil, engine, block,
		state.NewNoopReader(), state.NewNoopWriter(), nil, nil, log.New())
	require.NoError(t, err)
	require.Equal(t, types.RlpHashLogs(types.Logs{finalizeLog}), res.LogsHash)
}

type logOnFinalizeEngine struct {
	*ethash.FakeEthash
	log *types.Log
}

func (e *logOnFinalizeEngine) FinalizeAndAssemble(config *chain.Config, header *types.Header, ibs *state.TransactionState,
	txs types.Transactions, uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chain rules.ChainReader, syscall rules.SystemCall, call rules.Call, logger log.Logger,
) (*types.Block, types.FlatRequests, error) {
	ibs.AddLog(e.log)
	return e.FakeEthash.FinalizeAndAssemble(config, header, ibs, txs, uncles, receipts, withdrawals, chain, syscall, call, logger)
}

func TestExecuteBlockEphemerallyNumbersOnLogBlockWide(t *testing.T) {
	t.Parallel()
	engine := &logOnFinalizeEngine{FakeEthash: ethash.NewFaker(), log: &types.Log{Address: common.HexToAddress("0xfeed")}}
	initEngine := &logOnInitializeEngine{logOnFinalizeEngine: engine}
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}, nil, nil, nil, nil, nil)
	var indices []uint
	hooks := &tracing.Hooks{OnLog: func(l *types.Log) { indices = append(indices, uint(l.Index)) }}

	_, err := ExecuteBlockEphemerally(chain.TestChainBerlinConfig, &vm.Config{Tracer: hooks}, nil, initEngine, block,
		state.NewNoopReader(), state.NewNoopWriter(), nil, nil, log.New())
	require.NoError(t, err)
	require.Equal(t, []uint{0, 1}, indices)
}

type logOnInitializeEngine struct {
	*logOnFinalizeEngine
}

func (e *logOnInitializeEngine) Initialize(config *chain.Config, chain rules.ChainHeaderReader, header *types.Header,
	ibs *state.TransactionState, syscall rules.SysCallCustom, logger log.Logger, tracer *tracing.Hooks,
) error {
	ibs.AddLog(e.log)
	return e.FakeEthash.Initialize(config, chain, header, ibs, syscall, logger, tracer)
}

func TestExecuteBlockEphemerallyStatelessFailsOnReadError(t *testing.T) {
	t.Parallel()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	cfg := chain.TestChainBerlinConfig
	contract := common.HexToAddress("0xc0de")
	txn, err := types.SignTx(types.NewTransaction(0, contract, uint256.NewInt(0), 100_000, uint256.NewInt(1), nil), *types.LatestSignerForChainID(cfg.ChainID), key)
	require.NoError(t, err)
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000}, []types.Transaction{txn}, nil, nil, nil, nil)
	reader := contractReader{state.NewNoopReader(), accounts.InternAddress(contract), []byte{byte(vm.PUSH1), 0, byte(vm.BLOCKHASH), byte(vm.STOP)}}
	readErr := errors.New("header read failed")
	res, err := ExecuteBlockEphemerally(cfg, &vm.Config{StatelessExec: true}, func(uint64) (common.Hash, error) { return common.Hash{}, readErr },
		ethash.NewFaker(), block, reader, state.NewNoopWriter(), nil, nil, log.New())
	require.ErrorIs(t, err, readErr)
	require.Nil(t, res)
}

type contractReader struct {
	*state.NoopReader
	contract accounts.Address
	code     []byte
}

func (r contractReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(1_000_000)
	if addr == r.contract {
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(r.code))
	}
	return &acc, nil
}

func (r contractReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	if addr == r.contract {
		return r.code, nil
	}
	return nil, nil
}
