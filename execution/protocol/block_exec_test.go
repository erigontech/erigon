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
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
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

func TestSystemCallsShareCreatedAccountsAndCommitAdoptionsPerCall(t *testing.T) {
	t.Parallel()
	cfg := chain.TestChainOsakaConfig.Copy()
	cfg.AmsterdamTime, cfg.BogotaTime = common.NewUint64(0), common.NewUint64(0)
	header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(7), ParentBeaconBlockRoot: new(common.Hash)}
	ts := state.New(state.NewNoopReader()).WithTxContext(1, -1)
	defer ts.Close()

	template := common.HexToAddress("0xa000")
	firstAdopter := common.HexToAddress("0xa001")
	secondAdopter := common.HexToAddress("0xa002")
	runtime := []byte{byte(vm.STOP)}
	initcode := program.New().ReturnData(runtime).Bytes()
	child := types.CreateAddress2(params.BeaconRootsAddress.Value(), common.Hash{}, accounts.NewCode(initcode).Hash)

	// The first system call creates a source and calls a helper that adopts existing code.
	first := program.New().Create2(initcode, 0).Op(vm.POP).
		Call(nil, firstAdopter, 0, 0, 0, 0, 0).Op(vm.POP)
	// The second observes the first adoption, then tries to adopt the newly created source.
	second := program.New().Push(firstAdopter).Op(vm.EXTCODEHASH, vm.PUSH0, vm.SSTORE).
		Call(nil, secondAdopter, 0, 0, 0, 0, 0).Op(vm.POP)
	for addr, code := range map[common.Address][]byte{
		params.BeaconRootsAddress.Value():    first.Bytes(),
		params.HistoryStorageAddress.Value(): second.Bytes(),
		template:                             runtime,
		firstAdopter:                         program.New().Push(template).Op(vm.SETCODEFROM, vm.STOP).Bytes(),
		secondAdopter:                        program.New().Push(child).Op(vm.SETCODEFROM).Push(1).Op(vm.ADD, vm.PUSH0, vm.SSTORE).Bytes(),
	} {
		require.NoError(t, ts.SetCode(accounts.InternAddress(addr), code, tracing.CodeChangeUnspecified))
	}
	engine := merge.New(ethash.NewFaker())
	require.NoError(t, InitializeBlockExecution(engine, nil, header, cfg, ts, log.New(), nil))
	blockContext := NewEVMBlockContext(header, nil, engine, accounts.NilAddress, cfg)
	writes, err := ts.FinalizedWrites(blockContext.Rules(cfg))
	require.NoError(t, err)
	deployed, ok := writes.GetCode(accounts.InternAddress(child))
	require.True(t, ok)
	require.Equal(t, runtime, deployed.Val.Bytes)
	observedHash, ok := writes.GetStorage(params.HistoryStorageAddress, accounts.ZeroKey)
	require.True(t, ok)
	require.Equal(t, accounts.NewCode(runtime).Hash.Value(), common.Hash(observedHash.Val.Bytes32()))
	result, ok := writes.GetStorage(accounts.InternAddress(secondAdopter), accounts.ZeroKey)
	require.True(t, ok)
	require.Equal(t, uint64(1), result.Val.Uint64(), "the helper ran and SETCODEFROM returned zero")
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
