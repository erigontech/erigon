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
	"io"
	"maps"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/davecgh/go-spew/spew"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

var dumper = spew.ConfigState{Indent: "    "}

var debugTraceTransactionTests = []struct {
	txHash      string
	gas         uint64
	failed      bool
	returnValue string
}{
	{"3f3cb8a0e13ed2481f97f53f7095b9cbc78b6ffb779f2d3e565146371a8830ea", 21000, false, "0x"},
	{"f588c6426861d9ad25d5ccc12324a8d213f35ef1ed4153193f0c13eb81ca7f4a", 49189, false, "0x0000000000000000000000000000000000000000000000000000000000000001"},
	{"b6449d8e167a8826d050afe4c9f07095236ff769a985f02649b1023c2ded2059", 38899, false, "0x"},
}

var debugTraceTransactionNoRefundTests = []struct {
	txHash      string
	gas         uint64
	failed      bool
	returnValue string
}{
	{"3f3cb8a0e13ed2481f97f53f7095b9cbc78b6ffb779f2d3e565146371a8830ea", 21000, false, "0x"},
	{"f588c6426861d9ad25d5ccc12324a8d213f35ef1ed4153193f0c13eb81ca7f4a", 49189, false, "0x0000000000000000000000000000000000000000000000000000000000000001"},
	{"b6449d8e167a8826d050afe4c9f07095236ff769a985f02649b1023c2ded2059", 62899, false, "0x"},
}

func TestGetRawBlockAccessListRPCSpec(t *testing.T) {
	chainPack, client := newBlockAccessListRPCFixture(t)
	stored, pruned := nonCanonicalBlockAccessListHeaders(chainPack)
	availableRaw := marshalBlockAccessListBytesJSON(t, chainPack.Blocks[1].BlockAccessList())
	emptyRaw := marshalBlockAccessListBytesJSON(t, chainPack.Blocks[2].BlockAccessList())
	cases := []blockAccessListRPCCase{
		{name: "available by number", selector: "0x2", want: availableRaw},
		{name: "available by tag", selector: "safe", want: availableRaw},
		{name: "available by hash", selector: chainPack.Blocks[1].Hash().Hex(), want: availableRaw},
		{name: "empty by number", selector: "0x3", want: emptyRaw},
		{name: "empty by tag", selector: "latest", want: emptyRaw},
		{name: "empty by hash", selector: chainPack.Blocks[2].Hash().Hex(), want: emptyRaw},
		{name: "unknown number", selector: "0xff", errCode: -32001, errMessage: "Resource not found"},
		{name: "unknown hash", selector: common.Hash{}.Hex(), errCode: -32001, errMessage: "Resource not found"},
		{name: "pending", selector: "pending", errCode: -32001, errMessage: "Resource not found"},
		{name: "pre-Amsterdam by number", selector: "0x1", errCode: -32001, errMessage: "Resource not found"},
		{name: "pre-Amsterdam by tag", selector: "earliest", errCode: -32001, errMessage: "Resource not found"},
		{name: "pre-Amsterdam by hash", selector: chainPack.Blocks[0].Hash().Hex(), errCode: -32001, errMessage: "Resource not found"},
		{name: "pruned by number", selector: "0x4", errCode: 4444, errMessage: "Pruned history unavailable"},
		{name: "pruned by tag", selector: "finalized", errCode: 4444, errMessage: "Pruned history unavailable"},
		{name: "pruned by hash", selector: chainPack.Blocks[3].Hash().Hex(), errCode: 4444, errMessage: "Pruned history unavailable"},
		{name: "non-canonical stored", selector: stored.Hash().Hex(), want: availableRaw},
		{name: "non-canonical pruned", selector: pruned.Hash().Hex(), errCode: 4444, errMessage: "Pruned history unavailable"},
	}
	runBlockAccessListRPCCases(t, client, "debug_getRawBlockAccessList", cases)
}

func TestTraceBlockByNumber(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	stateCache := kvcache.New(kvcache.DefaultCoherentConfig)
	baseApi := NewBaseApi(nil, stateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	ethApi := newEthApiForTest(baseApi, m.DB, nil, nil)
	api := NewPrivateDebugAPI(baseApi, m.DB, nil, &rpccfg.DebugApiConfig{})
	for _, tt := range debugTraceTransactionTests {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		tx, err := ethApi.GetTransactionByHash(m.Ctx, common.HexToHash(tt.txHash))
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		if tx == nil {
			t.Fatalf("nil tx")
		}
		if tx.BlockHash == nil {
			t.Fatalf("nil block hash")
		}
		txcount, err := ethApi.GetBlockTransactionCountByHash(m.Ctx, *tx.BlockHash)
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		err = api.TraceBlockByNumber(m.Ctx, rpc.BlockNumber(tx.BlockNumber.ToInt().Uint64()), &tracersConfig.TraceConfig{}, s)
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		if err = s.Flush(); err != nil {
			t.Fatalf("error flusing: %v", err)
		}
		var er []ethapi.ExecutionResult
		if err = json.Unmarshal(buf.Bytes(), &er); err != nil {
			t.Fatalf("parsing result: %v", err)
		}
		if len(er) != int(*txcount) {
			t.Fatalf("incorrect length: %v", err)
		}
	}
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	err := api.TraceBlockByNumber(m.Ctx, rpc.LatestBlockNumber, &tracersConfig.TraceConfig{}, s)
	if err != nil {
		t.Errorf("traceBlock %v: %v", rpc.LatestBlockNumber, err)
	}
	if err = s.Flush(); err != nil {
		t.Fatalf("error flusing: %v", err)
	}
	var er []ethapi.ExecutionResult
	if err = json.Unmarshal(buf.Bytes(), &er); err != nil {
		t.Fatalf("parsing result: %v", err)
	}
}

func TestTraceBlockGasUsed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		amsterdam bool
		dataSize  int
	}{
		{name: "pre_amsterdam"},
		{name: "state_bound", amsterdam: true},
		{name: "execution_bound", amsterdam: true, dataSize: 10_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := chain.AllProtocolChanges.Copy()
			if !tc.amsterdam {
				cfg.AmsterdamTime = nil
			}
			m, bankKey, bankAddress := fundedBankGenesis(t, cfg)
			signer := types.LatestSignerForChainID(cfg.ChainID)
			gasPrice := uint256.NewInt(1_000_000_000)
			txns := []*types.LegacyTx{
				types.NewTransaction(0, common.HexToAddress("0x2000"), uint256.NewInt(1), 1_000_000, gasPrice, nil),
				types.NewTransaction(1, bankAddress, uint256.NewInt(0), 1_000_000, gasPrice, bytes.Repeat([]byte{1}, tc.dataSize)),
			}
			generated, err := m.GenerateChain(1, func(_ int, gen *blockgen.BlockGen) {
				gen.SetCoinbase(common.Address{1})
				for _, txn := range txns {
					signed, err := types.SignTx(txn, *signer, bankKey)
					require.NoError(t, err)
					gen.AddTx(signed)
				}
			})
			require.NoError(t, err)
			require.NoError(t, m.InsertChain(generated))
			receiptGasUsed := generated.Receipts[0][1].CumulativeGasUsed
			if tc.amsterdam {
				require.NotEqual(t, receiptGasUsed, generated.TopBlock.GasUsed())
			} else {
				require.Equal(t, receiptGasUsed, generated.TopBlock.GasUsed())
			}

			previousAssert := dbg.AssertEnabled
			dbg.AssertEnabled = true
			t.Cleanup(func() { dbg.AssertEnabled = previousAssert })
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			api := newDebugApiForTest(m)
			require.NotPanics(t, func() {
				require.NoError(t, api.TraceBlockByNumber(m.Ctx, 1, &tracersConfig.TraceConfig{}, stream))
			})
			require.NoError(t, stream.Flush())
			var traces []struct {
				Result struct {
					Gas uint64 `json:"gas"`
				} `json:"result"`
			}
			require.NoError(t, json.Unmarshal(buf.Bytes(), &traces))
			require.Len(t, traces, len(txns))
			for i, trace := range traces {
				require.Equal(t, generated.Receipts[0][i].GasUsed, trace.Result.Gas)
			}
		})
	}
}

type traceGasUsage struct {
	GasUsed        hexutil.Uint64  `json:"gasUsed"`
	RegularGasUsed *hexutil.Uint64 `json:"regularGasUsed"`
	StateGasUsed   *hexutil.Int64  `json:"stateGasUsed"`
	GasRefund      *hexutil.Uint64 `json:"gasRefund"`
}

func gasTracingTestChain(t *testing.T) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack, []ethapi.CallArgs) {
	t.Helper()
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	contract := common.HexToAddress("0x2000")
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config:   chain.AllProtocolChanges.Copy(),
		GasLimit: 60_000_000,
		Alloc: types.GenesisAlloc{
			sender: {Balance: big.NewInt(1e18)},
			contract: {Nonce: 1, Code: []byte{
				byte(vm.PUSH1), 0, byte(vm.CALLDATALOAD), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP),
			}},
			params.HistoryStorageAddress.Value(): {Nonce: 1, Code: sloadStub},
		},
	}))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gas := hexutil.Uint64(1_000_000)
	gasPrice := uint256.NewInt(1_000_000_000)
	calls := make([]ethapi.CallArgs, 0, 2)
	generated, err := m.GenerateChain(2, func(i int, gen *blockgen.BlockGen) {
		gen.SetCoinbase(common.Address{1})
		gen.AddWithdrawal(&types.Withdrawal{Index: hexutil.Uint64(i), Address: common.Address{0x30, byte(i)}, Amount: 1})
		if i != 0 {
			return
		}
		for nonce := range uint64(2) {
			data := make(hexutil.Bytes, 32)
			data[31] = byte(1 - nonce)
			txn, err := types.SignTx(types.NewTransaction(nonce, contract, uint256.NewInt(0), uint64(gas), gasPrice, data), *signer, key)
			require.NoError(t, err)
			gen.AddTx(txn)
			calls = append(calls, ethapi.CallArgs{
				From: &sender, To: &contract, Gas: &gas, GasPrice: (*hexutil.U256)(gasPrice),
				Nonce: new(hexutil.Uint64(nonce)), Data: &data,
			})
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	return m, generated, calls
}

func readGasTrace(t *testing.T, result any, trace func(*jsonstream.Stream) error) {
	t.Helper()
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	require.NoError(t, trace(stream))
	require.NoError(t, stream.Flush())
	require.NoError(t, json.Unmarshal(buf.Bytes(), result))
}

func TestTraceGasUsageAcrossRPCPaths(t *testing.T) {
	m, generated, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	tracer := "callTracer"
	config := &tracersConfig.TraceConfig{Tracer: &tracer}
	block := rpc.BlockNumberOrHashWithNumber(1)
	var blockTraces []struct {
		Result traceGasUsage `json:"result"`
	}
	readGasTrace(t, &blockTraces, func(stream *jsonstream.Stream) error {
		return api.TraceBlockByNumber(m.Ctx, 1, config, stream)
	})
	require.Len(t, blockTraces, len(calls))
	for i, trace := range blockTraces {
		require.EqualValues(t, types.ReceiptStatusSuccessful, generated.Receipts[0][i].Status)
		require.EqualValues(t, generated.Receipts[0][i].GasUsed, trace.Result.GasUsed)
		require.NotNil(t, trace.Result.RegularGasUsed)
		require.Positive(t, *trace.Result.RegularGasUsed)
		require.NotNil(t, trace.Result.StateGasUsed)
		require.NotNil(t, trace.Result.GasRefund)
	}
	require.EqualValues(t, params.StateGasPerStorageSet, *blockTraces[0].Result.StateGasUsed)
	require.Zero(t, *blockTraces[0].Result.GasRefund)
	require.Zero(t, *blockTraces[1].Result.StateGasUsed)
	require.Positive(t, *blockTraces[1].Result.GasRefund)

	var manyTraces [][]traceGasUsage
	readGasTrace(t, &manyTraces, func(stream *jsonstream.Stream) error {
		return api.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, StateContext{BlockNumber: block, TransactionIndex: new(0)}, config, stream)
	})
	require.Len(t, manyTraces, 1)
	require.Len(t, manyTraces[0], len(calls))
	for i, call := range calls {
		var txnTrace traceGasUsage
		readGasTrace(t, &txnTrace, func(stream *jsonstream.Stream) error {
			return api.TraceTransaction(m.Ctx, generated.Blocks[0].Transactions()[i].Hash(), config, stream)
		})
		require.Equal(t, blockTraces[i].Result, txnTrace, "transaction %d", i)

		callConfig := *config
		callConfig.TxIndex = new(hexutil.Uint(i))
		var callTrace traceGasUsage
		readGasTrace(t, &callTrace, func(stream *jsonstream.Stream) error {
			return api.TraceCall(m.Ctx, call, &block, (*DebugTraceCallConfig)(&callConfig), stream)
		})
		require.Equal(t, txnTrace, callTrace, "call %d", i)
		require.Equal(t, txnTrace, manyTraces[0][i], "call-many %d", i)
	}
}

// revertingContractOverride replaces the code gasTracingTestChain's transactions call with a REVERT.
func revertingContractOverride() *tracersConfig.TraceConfig {
	tracer := "callTracer"
	reverting := hexutil.Bytes{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.REVERT)}
	return &tracersConfig.TraceConfig{Tracer: &tracer, StateOverrides: &ethapi.StateOverrides{
		accounts.InternAddress(common.HexToAddress("0x2000")): {Code: &reverting},
	}}
}

type callTraceError struct {
	Error string `json:"error"`
}

func TestTraceBlockSeesStateOverrides(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	var traces []struct {
		Result callTraceError `json:"result"`
	}
	readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
		return api.TraceBlockByNumber(m.Ctx, 1, revertingContractOverride(), stream)
	})
	require.Len(t, traces, len(calls))
	for i, trace := range traces {
		require.Equal(t, "execution reverted", trace.Result.Error, "transaction %d", i)
	}
}

func TestTraceBlockRejectsInvalidOverridesBeforeWriting(t *testing.T) {
	m, _, _ := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	storage := map[common.Hash]common.Hash{}
	config := &tracersConfig.TraceConfig{StateOverrides: &ethapi.StateOverrides{
		accounts.InternAddress(common.HexToAddress("0x2000")): {State: &storage, StateDiff: &storage},
	}}
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	require.ErrorContains(t, api.TraceBlockByNumber(m.Ctx, 1, config, stream), "has both 'state' and 'stateDiff'")
	require.NoError(t, stream.Flush())
	require.Empty(t, buf.String())
}

func TestTraceTransactionSeesStateOverrides(t *testing.T) {
	m, generated, _ := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	var trace callTraceError
	readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
		return api.TraceTransaction(m.Ctx, generated.Blocks[0].Transactions()[0].Hash(), revertingContractOverride(), stream)
	})
	require.Equal(t, "execution reverted", trace.Error)
}

// The struct logger puts the error of an exceptional halt on the step of the halting opcode, with
// gasCost 0 and no stateGasCost, also when the halt is found while the opcode runs. A REVERT that
// completes, and the CALL whose callee halts, have no error.
func TestTraceCallStructLoggerHaltedStep(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	block := rpc.BlockNumberOrHashWithNumber(1)
	call := calls[0]
	call.Nonce, call.Data = nil, nil
	callee := common.HexToAddress("0x3000")
	for _, tc := range []struct {
		name   string
		code   hexutil.Bytes // code of the frame whose last step is checked
		gas    uint32        // gas the caller forwards; zero runs code in the root frame
		static bool          // the caller uses STATICCALL
		op     string
		halted bool
		cost   uint64 // gasCost of a step that completes
	}{
		{name: "invalid jump", code: hexutil.Bytes{byte(vm.PUSH1), 5, byte(vm.JUMP)}, gas: 100_000, op: "JUMP", halted: true},
		{name: "invalid jump in the root frame", code: hexutil.Bytes{byte(vm.PUSH1), 5, byte(vm.JUMP)}, op: "JUMP", halted: true},
		{name: "INVALID", code: hexutil.Bytes{byte(vm.INVALID)}, gas: 100_000, op: "INVALID", halted: true},
		{name: "return data out of bounds", code: hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.RETURNDATACOPY)}, gas: 100_000, op: "RETURNDATACOPY", halted: true},
		{name: "TSTORE in a static call", code: hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.TSTORE), byte(vm.STOP)}, gas: 100_000, static: true, op: "TSTORE", halted: true},
		{name: "memory out of gas", code: hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.PUSH4), 0x0f, 0xff, 0xff, 0xff, byte(vm.MSTORE)}, gas: 100_000, op: "MSTORE", halted: true},
		{name: "state gas out of gas", code: hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP)}, gas: 50_000, op: "SSTORE", halted: true},
		{name: "completed REVERT", code: hexutil.Bytes{byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.REVERT)}, gas: 100_000, op: "REVERT", cost: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			overrides := ethapi.StateOverrides{accounts.InternAddress(*call.To): {Code: &tc.code}}
			depth := 1
			if tc.gas != 0 {
				caller, callOp := hexutil.Bytes{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0)}, vm.STATICCALL
				if !tc.static {
					caller, callOp = append(caller, byte(vm.PUSH0)), vm.CALL // the value
				}
				caller = append(caller, byte(vm.PUSH2), 0x30, 0x00, byte(vm.PUSH3), byte(tc.gas>>16), byte(tc.gas>>8), byte(tc.gas),
					byte(callOp), byte(vm.POP), byte(vm.STOP))
				overrides = ethapi.StateOverrides{accounts.InternAddress(*call.To): {Code: &caller}, accounts.InternAddress(callee): {Code: &tc.code}}
				depth = 2
			}
			var trace struct {
				Failed     bool                         `json:"failed"`
				StructLogs []map[string]json.RawMessage `json:"structLogs"`
			}
			readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
				return api.TraceCall(m.Ctx, call, &block, &DebugTraceCallConfig{StateOverrides: &overrides}, stream)
			})
			require.Equal(t, depth == 1, trace.Failed)
			var last map[string]json.RawMessage
			for _, step := range trace.StructLogs {
				if string(step["depth"]) == fmt.Sprint(depth) {
					last = step
				} else {
					require.NotContains(t, step, "error", "a step of the caller")
				}
			}
			require.Equal(t, `"`+tc.op+`"`, string(last["op"]))
			require.NotContains(t, last, "stateGasCost")
			if tc.halted {
				var msg string
				require.NoError(t, json.Unmarshal(last["error"], &msg))
				require.NotEmpty(t, msg)
				require.JSONEq(t, `0`, string(last["gasCost"]))
				return
			}
			require.NotContains(t, last, "error")
			require.JSONEq(t, fmt.Sprint(tc.cost), string(last["gasCost"]))
		})
	}
}

// The struct logger reports at each step the refund counter from before the step. A step that
// halts reports it without the change its gas attempted, and the frame's failure undoes that change.
func TestTraceCallStructLoggerRefundBeforeStep(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	block := rpc.BlockNumberOrHashWithNumber(1)
	call := calls[0]
	call.Nonce, call.Data = nil, nil
	callee := common.HexToAddress("0x3000")
	caller := hexutil.Bytes{
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.SSTORE), // clears slot 0
		byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.SSTORE), // restores it
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0),
		byte(vm.PUSH2), 0x30, 0x00, byte(vm.PUSH2), 0x09, 0x60, byte(vm.CALL), // 2400 gas
		byte(vm.POP), byte(vm.STOP),
	}
	clear := hexutil.Bytes{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.STOP)}
	slots := map[common.Hash]common.Hash{{}: common.BigToHash(big.NewInt(1))}
	overrides := ethapi.StateOverrides{
		accounts.InternAddress(*call.To): {Code: &caller, StateDiff: &slots},
		accounts.InternAddress(callee):   {Code: &clear, StateDiff: &slots},
	}
	var trace struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
		return api.TraceCall(m.Ctx, call, &block, &DebugTraceCallConfig{StateOverrides: &overrides}, stream)
	})
	var sstores []int
	for i, step := range trace.StructLogs {
		if string(step["op"]) == `"SSTORE"` {
			sstores = append(sstores, i)
		}
	}
	require.Len(t, sstores, 3)
	refund := func(i int) string { return string(trace.StructLogs[i]["refund"]) }
	cleared, restored, failed := sstores[0], sstores[1], sstores[2]
	require.Empty(t, refund(cleared))
	require.NotEmpty(t, refund(cleared+1))
	require.Equal(t, refund(cleared+1), refund(restored))
	require.NotEqual(t, refund(restored), refund(restored+1))
	require.NotEmpty(t, refund(restored+1))
	require.Contains(t, trace.StructLogs[failed], "error")
	require.Equal(t, refund(restored+1), refund(failed))
	require.Equal(t, refund(restored+1), refund(failed+1), "the step after the call")
}

// Opcode 0x44 is PREVRANDAO after the merge.
func TestTraceCallStructLoggerNamesPrevRandao(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	block := rpc.BlockNumberOrHashWithNumber(1)
	call := calls[0]
	call.Nonce, call.Data = nil, nil
	code := hexutil.Bytes{byte(vm.DIFFICULTY), byte(vm.POP), byte(vm.STOP)}
	overrides := ethapi.StateOverrides{accounts.InternAddress(*call.To): {Code: &code}}
	var trace struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
		return api.TraceCall(m.Ctx, call, &block, &DebugTraceCallConfig{StateOverrides: &overrides}, stream)
	})
	require.NotEmpty(t, trace.StructLogs)
	require.JSONEq(t, `"PREVRANDAO"`, string(trace.StructLogs[0]["op"]))
}

func TestTraceCallManySeesStateOverrides(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	var traces [][]callTraceError
	readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
		return api.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(1), TransactionIndex: new(0)}, revertingContractOverride(), stream)
	})
	require.Len(t, traces, 1)
	require.Len(t, traces[0], len(calls))
	for i, trace := range traces[0] {
		require.Equal(t, "execution reverted", trace.Error, "call %d", i)
	}
}

func TestTraceCallManyRejectsInvalidPrecompileMoveBeforeWriting(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	moveTo := common.HexToAddress("0x3000")
	config := &tracersConfig.TraceConfig{StateOverrides: &ethapi.StateOverrides{
		accounts.InternAddress(common.HexToAddress("0x2000")): {MovePrecompileTo: &moveTo},
	}}
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	err := api.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(1), TransactionIndex: new(0)}, config, stream)
	require.ErrorContains(t, err, "is not a precompile")
	require.NoError(t, stream.Flush())
	require.Empty(t, buf.String())
}

func TestTraceCallManyRejectsFirstBundlePrecompileMoveBeforeWriting(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.PragueTime, cfg.OsakaTime, cfg.AmsterdamTime = common.NewUint64(100), common.NewUint64(100), common.NewUint64(100)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, GasLimit: 60_000_000, Timestamp: 100}))
	api := newDebugApiForTest(m)
	moveTo := common.HexToAddress("0x3000")
	config := &tracersConfig.TraceConfig{StateOverrides: &ethapi.StateOverrides{
		accounts.InternAddress(common.BytesToAddress([]byte{0x0b})): {MovePrecompileTo: &moveTo},
	}}
	prePrague := hexutil.Uint64(99)
	bundles := []Bundle{{Transactions: []ethapi.CallArgs{{To: &moveTo}}, BlockOverride: ethapi.BlockOverrides{Time: &prePrague}}}
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	err := api.TraceCallMany(m.Ctx, bundles, StateContext{BlockNumber: rpc.BlockNumberOrHashWithNumber(0), TransactionIndex: new(0)}, config, stream)
	require.ErrorContains(t, err, "is not a precompile")
	require.NoError(t, stream.Flush())
	require.Empty(t, buf.String())
}

func TestTraceBlockGasExcludesSystemChanges(t *testing.T) {
	m, generated, _ := gasTracingTestChain(t)
	api := newDebugApiForTest(m)
	ethAPI := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	previousAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = previousAssert })
	for i, block := range generated.Blocks {
		at := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block.NumberU64()))
		stored, err := ethAPI.GetStorageAt(m.Ctx, params.HistoryStorageAddress.Value(), hexutil.EncodeUint64(uint64(i)), &at)
		require.NoError(t, err)
		require.Equal(t, block.ParentHash(), stored)
		require.NotEqual(t, common.Hash{}, stored)
		require.Len(t, block.Withdrawals(), 1)
		balance, err := ethAPI.GetBalance(m.Ctx, block.Withdrawals()[0].Address, &at)
		require.NoError(t, err)
		require.Equal(t, uint256.NewInt(1_000_000_000), (*uint256.Int)(balance))
		var traces []struct {
			TxHash common.Hash `json:"txHash"`
			Result struct {
				Gas            uint64 `json:"gas"`
				RegularGasUsed uint64 `json:"regularGasUsed"`
				StateGasUsed   uint64 `json:"stateGasUsed"`
			} `json:"result"`
		}
		readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
			return api.TraceBlockByNumber(m.Ctx, rpc.BlockNumber(block.NumberU64()), nil, stream)
		})
		require.Len(t, traces, len(block.Transactions()))
		var executionGasUsed uint64
		var stateGasUsed uint64
		for j, trace := range traces {
			require.Equal(t, block.Transactions()[j].Hash(), trace.TxHash)
			require.Equal(t, generated.Receipts[i][j].GasUsed, trace.Result.Gas)
			executionGasUsed += trace.Result.RegularGasUsed
			stateGasUsed += trace.Result.StateGasUsed
		}
		require.Equal(t, max(executionGasUsed, stateGasUsed), block.GasUsed())
		if i == 0 {
			require.EqualValues(t, params.StateGasPerStorageSet, stateGasUsed)
		} else {
			require.Zero(t, block.GasUsed())
		}
	}
}

func TestTraceBlockByHash(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ethApi := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	api := newDebugApiForTest(m)
	for _, tt := range debugTraceTransactionTests {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		tx, err := ethApi.GetTransactionByHash(m.Ctx, common.HexToHash(tt.txHash))
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		txcount, err := ethApi.GetBlockTransactionCountByHash(m.Ctx, *tx.BlockHash)
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		err = api.TraceBlockByHash(m.Ctx, *tx.BlockHash, &tracersConfig.TraceConfig{}, s)
		if err != nil {
			t.Errorf("traceBlock %s: %v", tt.txHash, err)
		}
		if err = s.Flush(); err != nil {
			t.Fatalf("error flusing: %v", err)
		}
		var er []ethapi.ExecutionResult
		if err = json.Unmarshal(buf.Bytes(), &er); err != nil {
			t.Fatalf("parsing result: %v", err)
		}
		if len(er) != int(*txcount) {
			t.Fatalf("incorrect length: %v", err)
		}
	}
}

// TestTraceBlockByHashPrestateTracerCreate2MemoryOverflow verifies that an unexecutable
// CREATE2 memory range does not panic or abort the prestate trace.
// Its operands overflow the memory-end calculation, so gas validation fails before account creation.
// Previously, GetMemoryCopyPadded added the positive int64 CREATE2 offset and size; only their sum
// wrapped negative and compared less than the empty memory length. That branch passed the still-positive,
// enormous size to make([]byte, size), causing runtime error: makeslice: len out of range.
func TestTraceBlockByHashPrestateTracerCreate2MemoryOverflow(t *testing.T) {
	sender := common.HexToAddress("0x5b20612d8c4d585e69838429135cd507319cae63")
	coinbase := common.HexToAddress("0xf97e180c050e5ab072211ad2c213eb5aee4df134")
	rawTx := "0x02f902428501a462808d8210a184773594008504a817c800830f42408080b901e17fed31282eee3bc1bde857e940edef1cfc1089ae426cfad485a4294a48cf57f16a7f0000000000000000000000000000000000000000000000000000000000023207336bf5274d567553ac8781594d06335b92f55b7f000000000000000000000000000000000833533fc9ed23992d2157bd01cc78d86000527f60df1e9d9638c3c798058bd079c61adaca8132637f8592f6a04d179a3432751f6020527f000000000000000000000000000000000e5c168bccdaf1363808a6cc387f33b76040527fc36efc4a0cb56a5139bbf86f8670213223a6102906649e3d78965f6b3118da6a6060527f68aa8400dd534bc72632e36b15b3dfe9e0bb8ae6816e19860eca270c9e38bf786080527f0000000000000000000000000000000006a82cb45b36e3377f5f26fdb5d7ee7960a0527f255a035ab2406f80123e4793c8e796179b059b477e0634d8fe6901bad630c93860c0527f0000000000000000000000000000000017e91b2c49464944c1feefe6db5955c960e0527f5a673098b913a338f1303293a3985174eb47ab41e0227c634e73e21e62e2243f610100527f198b0c6015b2a3240b03153835e3176a1ef4e975442b00c264499c8a442ec43461012052608061010061014060006000600c5af1610100516101205161014051610160514600c001a0203bef105491f41d890b579382216a527d6b009ce3949a97d6ab1889daaa63c3a0131c13da1e75cb2238bb12b5545124d7a326ec22e5500bc20bde9f460c2b5ea2"
	tx, err := types.DecodeTransaction(common.FromHex(rawTx))
	require.NoError(t, err)
	require.Equal(t, common.HexToHash("0x13946ef4324d802e4b496a73d1f9b3789b21557de59d6f025e96435a2dbc9be4"), tx.Hash())
	cfg := chain.AllProtocolChanges.Copy()
	cfg.ChainName = "trace-create2-overflow"
	cfg.ChainID = uint256.NewInt(7052886157)
	gasLimit := uint64(0xb532b80)
	blobGasUsed := uint64(0)
	excessBlobGas := uint64(0)
	parentBeaconBlockRoot := common.HexToHash("0x194bddd170136ba17081d9d3a0791e76b21e73f1e8bc483fe36e8c9adade96ff")
	gspec := &types.Genesis{
		Config:                cfg,
		Timestamp:             0x6a476e64 - 10,
		GasLimit:              gasLimit,
		GasUsed:               gasLimit / 2,
		Difficulty:            uint256.NewInt(0),
		BaseFee:               uint256.NewInt(7),
		BlobGasUsed:           &blobGasUsed,
		ExcessBlobGas:         &excessBlobGas,
		ParentBeaconBlockRoot: &parentBeaconBlockRoot,
		Alloc: types.GenesisAlloc{
			sender:   {Balance: uint256.MustFromHex("0x28704d335b594c07").ToBig(), Nonce: 4257},
			coinbase: {Balance: uint256.MustFromHex("0x14a5fa81e10fd353696").ToBig()},
		},
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec))
	generated, err := m.GenerateChain(1, func(_ int, gen *blockgen.BlockGen) {
		gen.SetCoinbase(coinbase)
		gen.AddTx(tx)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	dbtx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer dbtx.Rollback()
	st := state.New(m.NewStateReader(dbtx))
	defer st.Close()
	senderBalance, err := st.GetBalance(accounts.InternAddress(sender))
	require.NoError(t, err)
	require.Equal(t, uint256.MustFromHex("0x2869323611617c47"), &senderBalance)
	senderNonce, err := st.GetNonce(accounts.InternAddress(sender))
	require.NoError(t, err)
	require.Equal(t, uint64(4258), senderNonce)
	coinbaseBalance, err := st.GetBalance(accounts.InternAddress(coinbase))
	require.NoError(t, err)
	require.Equal(t, uint256.MustFromHex("0x14a5faf390e46c23696"), &coinbaseBalance)
	tracer := "prestateTracer"
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	api := newDebugApiForTest(m)
	require.NoError(t, api.TraceBlockByHash(m.Ctx, generated.TopBlock.Hash(), &tracersConfig.TraceConfig{Tracer: &tracer}, stream))
	require.NoError(t, stream.Flush())
	var traces []struct {
		TxHash common.Hash `json:"txHash"`
		Result map[common.Address]struct {
			Balance *hexutil.Big `json:"balance"`
			Nonce   uint64       `json:"nonce"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &traces))
	require.Len(t, traces, 1)
	require.Equal(t, tx.Hash(), traces[0].TxHash)
	require.Empty(t, traces[0].Error)
	require.Len(t, traces[0].Result, 2)
	senderPrestate, ok := traces[0].Result[sender]
	require.True(t, ok)
	require.Equal(t, uint256.MustFromHex("0x28704d335b594c07").ToBig(), (*big.Int)(senderPrestate.Balance))
	require.Equal(t, uint64(4257), senderPrestate.Nonce)
	coinbasePrestate, ok := traces[0].Result[coinbase]
	require.True(t, ok)
	require.Equal(t, uint256.MustFromHex("0x14a5fa81e10fd353696").ToBig(), (*big.Int)(coinbasePrestate.Balance))
	require.Zero(t, coinbasePrestate.Nonce)
}

// TestTraceBlockPrestateDiffAfterSelfdestruct: a transaction touching an account
// an earlier transaction of the block destroyed traces in the block as it does alone.
func TestTraceBlockPrestateDiffAfterSelfdestruct(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config:   chain.TestChainOsakaConfig.Copy(),
		GasLimit: 60_000_000,
		Alloc:    types.GenesisAlloc{sender: {Balance: big.NewInt(1e18)}},
	}))
	// Transaction 0 creates and destroys the coinbase; transaction 1 pays it a tip.
	coinbase := types.CreateAddress(sender, 0)
	beneficiary := common.HexToAddress("0x3000")
	selfdestruct := append(append([]byte{byte(vm.PUSH20)}, beneficiary[:]...), byte(vm.SELFDESTRUCT))
	gasPrice := uint256.NewInt(1_000_000_000)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	generated, err := m.GenerateChain(1, func(_ int, gen *blockgen.BlockGen) {
		gen.SetCoinbase(coinbase)
		for _, txn := range []types.Transaction{
			types.NewContractCreation(0, uint256.NewInt(1), 500_000, gasPrice, selfdestruct),
			types.NewTransaction(1, common.HexToAddress("0x4000"), uint256.NewInt(1), 500_000, gasPrice, nil),
		} {
			signed, err := types.SignTx(txn, *signer, key)
			require.NoError(t, err)
			gen.AddTx(signed)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	for _, receipt := range generated.Receipts[0] {
		require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
	}

	api := newDebugApiForTest(m)
	tracer, tracerConfig := "prestateTracer", json.RawMessage(`{"diffMode":true}`)
	config := &tracersConfig.TraceConfig{Tracer: &tracer, TracerConfig: &tracerConfig}
	block := generated.Blocks[0]
	tip := new(uint256.Int).Sub(gasPrice, block.BaseFee())
	tip.Mul(tip, uint256.NewInt(generated.Receipts[0][1].GasUsed))
	// One CPU replays the block on one shared state; more trace each transaction
	// on its own.
	for _, tc := range []struct {
		name string
		cpus int
	}{{"sequential", 1}, {"parallel", 16}} {
		t.Run(tc.name, func(t *testing.T) {
			withReplayCPUs(t, tc.cpus)
			var blockTraces []struct {
				Result json.RawMessage `json:"result"`
			}
			readGasTrace(t, &blockTraces, func(stream *jsonstream.Stream) error {
				return api.TraceBlockByNumber(m.Ctx, 1, config, stream)
			})
			require.Len(t, blockTraces, len(block.Transactions()))
			for i, txn := range block.Transactions() {
				var txnTrace json.RawMessage
				readGasTrace(t, &txnTrace, func(stream *jsonstream.Stream) error {
					return api.TraceTransaction(m.Ctx, txn.Hash(), config, stream)
				})
				require.JSONEq(t, string(txnTrace), string(blockTraces[i].Result), "transaction %d", i)
			}

			var diff struct {
				Post map[common.Address]struct {
					Balance *hexutil.U256 `json:"balance"`
				} `json:"post"`
			}
			require.NoError(t, json.Unmarshal(blockTraces[1].Result, &diff))
			post, ok := diff.Post[coinbase]
			require.True(t, ok, "%s", blockTraces[1].Result)
			require.Equal(t, (*hexutil.U256)(tip), post.Balance)
		})
	}
}

func TestTraceTransaction(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	for _, tt := range debugTraceTransactionTests {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		err := api.TraceTransaction(m.Ctx, common.HexToHash(tt.txHash), &tracersConfig.TraceConfig{}, s)
		if err != nil {
			t.Errorf("traceTransaction %s: %v", tt.txHash, err)
		}
		if err = s.Flush(); err != nil {
			t.Fatalf("error flusing: %v", err)
		}
		var er ethapi.ExecutionResult
		if err = json.Unmarshal(buf.Bytes(), &er); err != nil {
			t.Fatalf("parsing result: %v, %s", err, buf.String())
		}
		if er.Gas != tt.gas {
			t.Errorf("wrong gas for transaction %s, got %d, expected %d", tt.txHash, er.Gas, tt.gas)
		}
		if er.Failed != tt.failed {
			t.Errorf("wrong failed flag for transaction %s, got %t, expected %t", tt.txHash, er.Failed, tt.failed)
		}
		if er.ReturnValue != tt.returnValue {
			t.Errorf("wrong return value for transaction %s, got %s, expected %s", tt.txHash, er.ReturnValue, tt.returnValue)
		}
	}
}

func TestTraceTransactionNotFound(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)

	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	err := api.TraceTransaction(m.Ctx, common.HexToHash("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"), &tracersConfig.TraceConfig{}, s)
	require.ErrorContains(t, err, "transaction not found")
}

// TestTraceErrorPathsWriteNoStream verifies that streaming trace methods write nothing to the
// stream on early error paths. This is required for JSON-RPC 2.0 compliance: the handler omits
// the "result" field when the stream is untouched, producing {error:...} without result:null.
func TestTraceErrorPathsWriteNoStream(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)

	newStream := func() (*bytes.Buffer, *jsonstream.Stream) {
		var buf bytes.Buffer
		return &buf, jsonstream.New(&buf)
	}

	t.Run("TraceBlockByNumber_genesis", func(t *testing.T) {
		buf, s := newStream()
		err := api.TraceBlockByNumber(m.Ctx, rpc.BlockNumber(0), &tracersConfig.TraceConfig{}, s)
		require.ErrorContains(t, err, "genesis is not traceable")
		require.NoError(t, s.Flush())
		require.Empty(t, buf.Bytes(), "stream must be empty on early error")
	})

	t.Run("TraceBlockByHash_genesis", func(t *testing.T) {
		var genesisHash common.Hash
		require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
			genesisHash, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 0)
			return nil
		}))
		buf, s := newStream()
		err := api.TraceBlockByHash(m.Ctx, genesisHash, &tracersConfig.TraceConfig{}, s)
		require.ErrorContains(t, err, "genesis is not traceable")
		require.NoError(t, s.Flush())
		require.Empty(t, buf.Bytes(), "stream must be empty on early error")
	})

	t.Run("TraceTransaction_genesis", func(t *testing.T) {
		buf, s := newStream()
		err := api.TraceTransaction(m.Ctx, common.HexToHash("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"), &tracersConfig.TraceConfig{}, s)
		require.ErrorContains(t, err, "transaction not found")
		require.NoError(t, s.Flush())
		require.Empty(t, buf.Bytes(), "stream must be empty on early error")
	})

	from := common.Address{0xFF}
	to := common.Address{0x01}
	gas := hexutil.Uint64(21000)
	gasPrice := hexutil.U256(*uint256.NewInt(1e9))
	traceCallArgs := ethapi.CallArgs{From: &from, To: &to, Gas: &gas, GasPrice: &gasPrice}
	for _, tc := range []struct {
		name   string
		tracer string
	}{
		{"streaming", ""},
		{"callTracer", "callTracer"},
	} {
		t.Run("TraceCall_execution_error_"+tc.name, func(t *testing.T) {
			var cfg *tracersConfig.TraceConfig
			if tc.tracer != "" {
				name := tc.tracer
				cfg = &tracersConfig.TraceConfig{Tracer: &name}
			}
			buf, s := newStream()
			blockNr := rpc.BlockNumberOrHashWithNumber(1)
			err := api.TraceCall(m.Ctx, traceCallArgs, &blockNr, (*DebugTraceCallConfig)(cfg), s)
			require.Error(t, err)
			require.NoError(t, s.Flush())
			require.Empty(t, buf.Bytes(), "stream must be empty on execution error so handler omits result field")
		})
	}

	tracer := "callTracer"
	timeout := "garbage"
	badTimeoutCfg := &tracersConfig.TraceConfig{Tracer: &tracer, Timeout: &timeout}

	t.Run("TraceTransaction_bad_timeout", func(t *testing.T) {
		buf, s := newStream()
		err := api.TraceTransaction(m.Ctx, common.HexToHash(debugTraceTransactionTests[0].txHash), badTimeoutCfg, s)
		require.Error(t, err)
		require.NoError(t, s.Flush())
		require.Empty(t, buf.Bytes(), "stream must be empty on AssembleTracer error so handler omits result field")
	})

	t.Run("TraceCall_bad_timeout", func(t *testing.T) {
		buf, s := newStream()
		blockNr := rpc.BlockNumberOrHashWithNumber(1)
		err := api.TraceCall(m.Ctx, traceCallArgs, &blockNr, (*DebugTraceCallConfig)(badTimeoutCfg), s)
		require.Error(t, err)
		require.NoError(t, s.Flush())
		require.Empty(t, buf.Bytes(), "stream must be empty on AssembleTracer error so handler omits result field")
	})
}

func (c *baseFeeTestChain) debugAPI() *DebugAPIImpl {
	return newDebugApiForTest(c.m)
}

// callDebugTraceCall invokes debug_traceCall with the given args and
// BlockOverrides, and returns the call's return data.
func callDebugTraceCall(t *testing.T, api *DebugAPIImpl, args ethapi.CallArgs, overrides *ethapi.BlockOverrides) string {
	t.Helper()

	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	err := api.TraceCall(context.Background(), args, nil, &DebugTraceCallConfig{
		BlockOverrides: overrides,
	}, s)
	require.NoError(t, err)
	require.NoError(t, s.Flush())

	var er ethapi.ExecutionResult
	require.NoError(t, json.Unmarshal(buf.Bytes(), &er))
	return er.ReturnValue
}

func TestDebugTraceCallBlockOverridesBaseFeeAffectsGasPrice(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	c := newBaseFeeTestChain(t, chain.AllProtocolChanges)
	contractAddr := c.deployOpcodeContract(t, opGasprice)

	args := ethapi.CallArgs{
		From:                 &c.bankAddress,
		To:                   &contractAddr,
		Gas:                  newUint64(100_000),
		MaxFeePerGas:         (*hexutil.U256)(uint256.NewInt(100)),
		MaxPriorityFeePerGas: (*hexutil.U256)(uint256.NewInt(2)),
	}
	returnValue := callDebugTraceCall(t, c.debugAPI(), args, &ethapi.BlockOverrides{
		BaseFeePerGas: (*hexutil.U256)(uint256.NewInt(10)),
	})
	// effective gas price = BaseFeePerGas(10) + MaxPriorityFeePerGas(2) = 12 = 0xc
	require.Equal(t, "0x000000000000000000000000000000000000000000000000000000000000000c", returnValue)
}

func TestDebugTraceCallBlockOverridesOtherFieldsAffectOpcodes(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	for _, tc := range blockOverrideOpcodeCases() {
		t.Run(tc.name, func(t *testing.T) {
			c := newBaseFeeTestChain(t, chain.AllProtocolChanges)
			contractAddr := c.deployOpcodeContract(t, tc.opcode)

			args := ethapi.CallArgs{From: &c.bankAddress, To: &contractAddr}
			returnValue := callDebugTraceCall(t, c.debugAPI(), args, tc.override)
			require.Equal(t, hexutil.Bytes(tc.expected).String(), returnValue)
		})
	}
}

// TestUnpricedBlobsIgnoreBlobBaseFeeOverride pins that a call naming blob fields
// without pricing them reads BLOBBASEFEE as zero even when blockOverrides raises
// the block's blob fee, and that eth_call and debug_traceCall answer alike.
func TestUnpricedBlobsIgnoreBlobBaseFeeOverride(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	const zeroWord = "0x0000000000000000000000000000000000000000000000000000000000000000"

	c := newBaseFeeTestChain(t, chain.AllProtocolChanges)
	contractAddr := c.deployOpcodeContract(t, opBlobbasefee)
	args := ethapi.CallArgs{
		From:                &c.bankAddress,
		To:                  &contractAddr,
		BlobVersionedHashes: []common.Hash{{1}},
	}
	overrides := &ethapi.BlockOverrides{BlobBaseFee: (*hexutil.U256)(uint256.NewInt(777))}

	require.Equal(t, zeroWord, callDebugTraceCall(t, c.debugAPI(), args, overrides))

	result, err := ethCall(newTestEthAPIWithFilters(t, c.m), context.Background(), args, nil, nil, overrides)
	require.NoError(t, err)
	require.Equal(t, zeroWord, result.String())
}

// TestPricedBlobsCompareFeeCapToBlobBaseFeeOverride pins that a priced blob call
// compares the caller's blob fee cap against the overridden block blob fee:
// below it the call is rejected, as eth_estimateGas rejects it, at or above it
// the call traces and reads BLOBBASEFEE as the override.
func TestPricedBlobsCompareFeeCapToBlobBaseFeeOverride(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	c := newBaseFeeTestChain(t, chain.AllProtocolChanges)
	contractAddr := c.deployOpcodeContract(t, opBlobbasefee)
	argsWithFeeCap := func(feeCap uint64) ethapi.CallArgs {
		return ethapi.CallArgs{
			From:                &c.bankAddress,
			To:                  &contractAddr,
			MaxFeePerBlobGas:    (*hexutil.U256)(uint256.NewInt(feeCap)),
			BlobVersionedHashes: []common.Hash{{1}},
		}
	}
	blobBaseFee := func(fee uint64) *ethapi.BlockOverrides {
		return &ethapi.BlockOverrides{BlobBaseFee: (*hexutil.U256)(uint256.NewInt(fee))}
	}

	t.Run("fee cap below the override", func(t *testing.T) {
		var buf bytes.Buffer
		err := c.debugAPI().TraceCall(context.Background(), argsWithFeeCap(10), nil, &DebugTraceCallConfig{
			BlockOverrides: blobBaseFee(11),
		}, jsonstream.New(&buf))
		require.ErrorIs(t, err, protocol.ErrMaxFeePerBlobGas)
	})

	t.Run("fee cap equal to the override", func(t *testing.T) {
		returnValue := callDebugTraceCall(t, c.debugAPI(), argsWithFeeCap(10), blobBaseFee(10))
		require.Equal(t, "0x000000000000000000000000000000000000000000000000000000000000000a", returnValue)
	})

	t.Run("fee cap above the override", func(t *testing.T) {
		returnValue := callDebugTraceCall(t, c.debugAPI(), argsWithFeeCap(11), blobBaseFee(10))
		require.Equal(t, "0x000000000000000000000000000000000000000000000000000000000000000a", returnValue)
	})
}

// TestTraceBlockErrorBeforeWrite verifies traceBlock produces valid JSON when AssembleTracer fails
// before any write: each tx object has "error" but no "result" field.
func TestTraceBlockErrorBeforeWrite(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	ethApi := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	tx, err := ethApi.GetTransactionByHash(m.Ctx, common.HexToHash(debugTraceTransactionTests[0].txHash))
	require.NoError(t, err)
	require.NotNil(t, tx)
	blockNum := rpc.BlockNumber(tx.BlockNumber.ToInt().Uint64())

	// Invalid timeout makes AssembleTracer fail before any write, so the tx object gets only "error".
	tracer := "callTracer"
	timeout := "garbage"
	cfg := &tracersConfig.TraceConfig{Tracer: &tracer, Timeout: &timeout}

	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	require.NoError(t, api.TraceBlockByNumber(m.Ctx, blockNum, cfg, s))
	require.NoError(t, s.Flush())

	var entries []json.RawMessage
	require.NoError(t, json.Unmarshal(buf.Bytes(), &entries), "traceBlock output is not valid JSON: %s", buf.String())
	require.NotEmpty(t, entries)
	for i, entry := range entries {
		var obj map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(entry, &obj), "tx entry %d is not a JSON object", i)
		require.Contains(t, obj, "txHash", "tx entry %d missing txHash", i)
		require.Contains(t, obj, "error", "tx entry %d: error must be inside the tx object, not at array level", i)
		require.NotContains(t, obj, "result", "tx entry %d: result must not be written when error occurs before any write", i)
		var reason string
		require.NoError(t, json.Unmarshal(obj["error"], &reason), "tx entry %d: error must be a string, not an RPC error object: %s", i, obj["error"])
		require.Contains(t, reason, "garbage", "tx entry %d", i)
	}
}

// TestTraceBlockErrorAfterWrite: when a tracer starts writing the result before an error occurs,
// the partial result is sealed back to the tx-object level and "error" follows it.
func TestTraceBlockErrorAfterWrite(t *testing.T) {
	var buf bytes.Buffer
	s := jsonstream.New(&buf)

	// Replicate the per-tx structure of the traceBlock loop.
	s.WriteArrayStart()
	s.WriteObjectStart()
	s.Field("txHash")
	s.WriteString("0xdeadbeef")
	err := rpc.WriteFieldOrRewind(s, "result", func(*jsonstream.Stream) error {
		s.WriteObjectStart()
		s.Field("from")
		s.WriteString("0xabcd")
		return errors.New("partial write error")
	})
	require.Error(t, err)
	s.Field("error").WriteString(err.Error())
	s.WriteObjectEnd()

	s.WriteArrayEnd()
	require.NoError(t, s.Flush())

	var entries []json.RawMessage
	require.NoError(t, json.Unmarshal(buf.Bytes(), &entries), "traceBlock output is not valid JSON: %s", buf.String())
	require.Len(t, entries, 1)
	var obj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entries[0], &obj), "tx entry is not a JSON object")
	require.Contains(t, obj, "txHash")
	require.Contains(t, obj, "result", "a result the tracer started must be kept")
	require.Contains(t, obj, "error", "error must be inside the tx object, not at array level")
	var reason string
	require.NoError(t, json.Unmarshal(obj["error"], &reason), "error must be a string: %s", obj["error"])
	require.Equal(t, "partial write error", reason)
	var resultObj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(obj["result"], &resultObj), "result must be valid JSON: %s", obj["result"])
}

func TestTraceTransactionNoRefund(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	for _, tt := range debugTraceTransactionNoRefundTests {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		norefunds := true
		err := api.TraceTransaction(m.Ctx, common.HexToHash(tt.txHash), &tracersConfig.TraceConfig{NoRefunds: &norefunds}, s)
		if err != nil {
			t.Errorf("traceTransaction %s: %v", tt.txHash, err)
		}
		if err = s.Flush(); err != nil {
			t.Fatalf("error flusing: %v", err)
		}
		var er ethapi.ExecutionResult
		if err = json.Unmarshal(buf.Bytes(), &er); err != nil {
			t.Fatalf("parsing result: %v", err)
		}
		if er.Gas != tt.gas {
			t.Errorf("wrong gas for transaction %s, got %d, expected %d", tt.txHash, er.Gas, tt.gas)
		}
		if er.Failed != tt.failed {
			t.Errorf("wrong failed flag for transaction %s, got %t, expected %t", tt.txHash, er.Failed, tt.failed)
		}
		if er.ReturnValue != tt.returnValue {
			t.Errorf("wrong return value for transaction %s, got %s, expected %s", tt.txHash, er.ReturnValue, tt.returnValue)
		}
	}
}

func TestStorageRangeAt(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	t.Run("invalid addr", func(t *testing.T) {
		var block4 *types.Block
		var err error
		err = m.DB.View(m.Ctx, func(tx kv.Tx) error {
			block4, err = m.BlockReader.BlockByNumber(m.Ctx, tx, 4)
			return err
		})
		require.NoError(t, err)
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf55")
		expect := StorageRangeResult{storageMap{}, nil}
		result, err := api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(block4.Hash(), true), 0, addr, nil, 100)
		require.NoError(t, err)
		require.Equal(t, expect, result)
	})
	t.Run("block 4, addr 1", func(t *testing.T) {
		var block4 *types.Block
		err := m.DB.View(m.Ctx, func(tx kv.Tx) error {
			block4, _ = m.BlockReader.BlockByNumber(m.Ctx, tx, 4)
			return nil
		})
		require.NoError(t, err)
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
		keys := []common.Hash{ // hashes of Keys of storage
			common.HexToHash("0x405787fa12a823e0f2b7631cc41b3ba8828b3321ca811111fa75cd3aa3bb5ace"),
			common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000002"),
		}
		storage := storageMap{
			keys[0]: {Key: &keys[1], Value: common.HexToHash("0000000000000000000000000d3ab14bbad3d99f4203bd7a11acb94882050e7e")},
		}
		expect := StorageRangeResult{storageMap{keys[0]: storage[keys[0]]}, nil}

		result, err := api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(block4.Hash(), true), 0, addr, nil, 100)
		require.NoError(t, err)
		require.Equal(t, expect, result)
	})
	t.Run("block latest, addr 1", func(t *testing.T) {
		var latestBlock *types.Block
		err := m.DB.View(m.Ctx, func(tx kv.Tx) (err error) {
			latestBlock, err = m.BlockReader.CurrentBlock(tx)
			return err
		})
		require.NoError(t, err)
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
		keys := []common.Hash{ // hashes of Keys of storage
			common.HexToHash("0x290decd9548b62a8d60345a988386fc84ba6bc95484008f6362f93160ef3e563"),
			common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000000"),

			common.HexToHash("0x405787fa12a823e0f2b7631cc41b3ba8828b3321ca811111fa75cd3aa3bb5ace"),
			common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000002"),

			common.HexToHash("0xb077f7530a1364c54ee00cf94ba99175db81e7e002c97e344aa5d3c4908617c4"),
			common.HexToHash("0x9541d803110b392ecde8e03af7ae34d4457eb4934dac09903ccee819bec4a355"),

			common.HexToHash("0xb6b80924ee71b506e16a000e00b0f8f3a82f53791c6b87f5958fdf562f3d12c8"),
			common.HexToHash("0xf41f8421ae8c8d7bb78783a0bdadb801a5f895bea868c1d867ae007558809ef1"),
		}
		storage := storageMap{
			keys[0]: {Key: &keys[1], Value: common.HexToHash("0x000000000000000000000000000000000000000000000000000000000000000a")},
			keys[2]: {Key: &keys[3], Value: common.HexToHash("0x0000000000000000000000000d3ab14bbad3d99f4203bd7a11acb94882050e7e")},
			keys[4]: {Key: &keys[5], Value: common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000003")},
			keys[6]: {Key: &keys[7], Value: common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000007")},
		}
		expect := StorageRangeResult{
			storageMap{keys[0]: storage[keys[0]], keys[2]: storage[keys[2]], keys[4]: storage[keys[4]], keys[6]: storage[keys[6]]},
			nil,
		}

		result, err := api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, 100)
		require.NoError(t, err)
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}

		// limited — default Erigon mode returns nextKey as raw key
		result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, 2)
		require.NoError(t, err)
		expect = StorageRangeResult{storageMap{keys[0]: storage[keys[0]], keys[2]: storage[keys[2]]}, &keys[5]}
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}

		// start from something, limited
		result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, expect.NextKey[:], 2)
		require.NoError(t, err)
		expect = StorageRangeResult{storageMap{keys[4]: storage[keys[4]], keys[6]: storage[keys[6]]}, nil}
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}
	})
}

func TestStorageRangeAtGethCompat(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GethCompatibility: true})
	t.Run("block latest, addr 1", func(t *testing.T) {
		var latestBlock *types.Block
		err := m.DB.View(m.Ctx, func(tx kv.Tx) (err error) {
			latestBlock, err = m.BlockReader.CurrentBlock(tx)
			return err
		})
		require.NoError(t, err)
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
		keys := []common.Hash{ // pairs: (seckey, rawkey) — ordered by seckey (keccak256 hash)
			common.HexToHash("0x290decd9548b62a8d60345a988386fc84ba6bc95484008f6362f93160ef3e563"),
			common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000000"),

			common.HexToHash("0x405787fa12a823e0f2b7631cc41b3ba8828b3321ca811111fa75cd3aa3bb5ace"),
			common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000002"),

			common.HexToHash("0xb077f7530a1364c54ee00cf94ba99175db81e7e002c97e344aa5d3c4908617c4"),
			common.HexToHash("0x9541d803110b392ecde8e03af7ae34d4457eb4934dac09903ccee819bec4a355"),

			common.HexToHash("0xb6b80924ee71b506e16a000e00b0f8f3a82f53791c6b87f5958fdf562f3d12c8"),
			common.HexToHash("0xf41f8421ae8c8d7bb78783a0bdadb801a5f895bea868c1d867ae007558809ef1"),
		}
		storage := storageMap{
			keys[0]: {Key: &keys[1], Value: common.HexToHash("0x000000000000000000000000000000000000000000000000000000000000000a")},
			keys[2]: {Key: &keys[3], Value: common.HexToHash("0x0000000000000000000000000d3ab14bbad3d99f4203bd7a11acb94882050e7e")},
			keys[4]: {Key: &keys[5], Value: common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000003")},
			keys[6]: {Key: &keys[7], Value: common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000007")},
		}

		// all entries
		expect := StorageRangeResult{
			storageMap{keys[0]: storage[keys[0]], keys[2]: storage[keys[2]], keys[4]: storage[keys[4]], keys[6]: storage[keys[6]]},
			nil,
		}
		result, err := api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, 100)
		require.NoError(t, err)
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}

		// limited — geth-compat mode returns nextKey as hashed key (seckey)
		result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, 2)
		require.NoError(t, err)
		expect = StorageRangeResult{storageMap{keys[0]: storage[keys[0]], keys[2]: storage[keys[2]]}, &keys[4]}
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}

		// start from nextKey (hashed), limited — pagination
		result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, expect.NextKey[:], 2)
		require.NoError(t, err)
		expect = StorageRangeResult{storageMap{keys[4]: storage[keys[4]], keys[6]: storage[keys[6]]}, nil}
		if !reflect.DeepEqual(result, expect) {
			t.Fatalf("wrong result:\ngot %s\nwant %s", dumper.Sdump(result), dumper.Sdump(&expect))
		}

		// negative maxResult should be handled safely and must not panic.
		result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, -1)
		require.NoError(t, err)
		require.Empty(t, result.Storage)
		require.NotNil(t, result.NextKey)
		require.Equal(t, keys[0], *result.NextKey)

		for _, maxResult := range []int{100_000_000_000, math.MaxInt} {
			result, err = api.StorageRangeAt(m.Ctx, rpc.BlockNumberOrHashWithHash(latestBlock.Hash(), true), 0, addr, nil, maxResult)
			require.NoError(t, err)
			expect = StorageRangeResult{storage, nil}
			if !reflect.DeepEqual(result, expect) {
				t.Fatalf("maxResult %d: wrong result:\ngot %s\nwant %s", maxResult, dumper.Sdump(result), dumper.Sdump(&expect))
			}
		}
	})
}

func TestStorageRangeAtBlockSelector(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	server := rpc.NewServer(1, false, false, false, log.New(), 0)
	defer server.Stop()
	require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(newDebugApiForTest(m))))
	client := rpc.DialInProc(server, log.New())
	defer client.Close()

	addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
	call := func(block any) (json.RawMessage, error) {
		var result json.RawMessage
		err := client.CallContext(m.Ctx, &result, "debug_storageRangeAt", block, 0, addr, "0x", 100)
		return result, err
	}
	var block4, latest *types.Block
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) (err error) {
		if block4, err = m.BlockReader.BlockByNumber(m.Ctx, tx, 4); err != nil {
			return err
		}
		latest, err = m.BlockReader.CurrentBlock(tx)
		return err
	}))

	for _, tt := range []struct {
		name     string
		selector any
		block    *types.Block
	}{
		{"latest tag", "latest", latest},
		{"number", "0x4", block4},
		{"number object", map[string]any{"blockNumber": "0x4"}, block4},
		{"hash object", map[string]any{"blockHash": block4.Hash()}, block4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			want, err := call(tt.block.Hash())
			require.NoError(t, err)
			require.Contains(t, string(want), `"value"`)
			got, err := call(tt.selector)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(got))
		})
	}

	for _, tt := range []struct {
		name     string
		selector any
		message  string
	}{
		{"pending tag", "pending", errPendingStateNotSupported.Error()},
		{"number above the head", hexutil.Uint64(latest.NumberU64() + 1), "not found"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := call(tt.selector)
			require.ErrorContains(t, err, tt.message)
		})
	}
}

func TestAccountRange(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)

	t.Run("valid account", func(t *testing.T) {
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf55")
		n := rpc.BlockNumber(1)
		result, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts, 2)

		n = rpc.BlockNumber(7)
		result, err = api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts, 3)
	})
	t.Run("valid contract", func(t *testing.T) {
		addr := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")

		n := rpc.BlockNumber(1)
		result, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts, 1)

		n = rpc.BlockNumber(7)
		result, err = api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts, 2)

		n = rpc.BlockNumber(10)
		result, err = api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts, 2)
	})
	t.Run("with storage", func(t *testing.T) {
		addr := common.HexToAddress("0x920fd5070602feaea2e251e9e7238b6c376bcae5")

		n := rpc.BlockNumber(1)
		result, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 1, false, false, nil)
		require.NoError(t, err)
		require.Empty(t, result.Accounts)

		n = rpc.BlockNumber(7)
		result, err = api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 1, false, false, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts[addr].Storage, 35)

		n = rpc.BlockNumber(10)
		result, err = api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 1, false, false, nil)
		require.NoError(t, err)
		require.Len(t, result.Accounts[addr].Storage, 35)
		require.Equal(t, 1, int(result.Accounts[addr].Nonce))
		for _, v := range result.Accounts {
			hashedCode := crypto.Keccak256Hash(v.Code)
			require.Equal(t, v.CodeHash.String(), hashedCode.String())
		}
	})
	t.Run("incompletes=true is accepted", func(t *testing.T) {
		addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf55")
		n := rpc.BlockNumber(1)
		without, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, nil)
		require.NoError(t, err)
		incompletes := true
		with, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, addr[:], 10, true, true, &incompletes)
		require.NoError(t, err)
		require.Equal(t, without, with)
	})
	t.Run("prefix start right-pads to address boundary", func(t *testing.T) {
		n := rpc.BlockNumber(1)
		prefix := []byte{0x53, 0x7e}
		resultPrefix, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, prefix, 10, true, true, nil)
		require.NoError(t, err)
		var padded common.Address
		copy(padded[:], prefix)
		resultPadded, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, padded[:], 10, true, true, nil)
		require.NoError(t, err)
		require.Equal(t, resultPadded, resultPrefix)
	})
	t.Run("empty key returns error", func(t *testing.T) {
		n := rpc.BlockNumber(1)
		_, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, []byte{}, 10, true, true, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "empty")
	})
	t.Run("32-byte key returns error", func(t *testing.T) {
		key32 := make([]byte, 32)
		n := rpc.BlockNumber(1)
		_, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, key32, 10, true, true, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "32-byte")
	})
	t.Run("oversized key returns error", func(t *testing.T) {
		key21 := make([]byte, 21)
		n := rpc.BlockNumber(1)
		_, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, key21, 10, true, true, nil)
		require.ErrorContains(t, err, "at most 20 bytes")
	})
	t.Run("byte array element out of range returns error", func(t *testing.T) {
		n := rpc.BlockNumber(1)
		for _, b := range []float64{0x53 + 256, -1, 83.5} {
			_, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &n}, []any{b, float64(0x7e)}, 10, true, true, nil)
			require.ErrorContains(t, err, "invalid byte value", "element %v", b)
		}
	})
}

func TestAccountRangeNextIsTheStartOfTheNextPage(t *testing.T) {
	t.Parallel()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	type accountPage struct {
		Accounts map[common.Address]any
		Next     string
	}
	readPage := func(start string, maxResults int) accountPage {
		result, err := api.AccountRange(m.Ctx, latest, start, maxResults, true, true, nil)
		require.NoError(t, err)
		encoded, err := json.Marshal(result)
		require.NoError(t, err)
		var page accountPage
		require.NoError(t, json.Unmarshal(encoded, &page))
		return page
	}

	all := readPage("0x00", 0)
	require.Empty(t, all.Next)
	require.Greater(t, len(all.Accounts), 2)

	paged := map[common.Address]any{}
	for start := "0x00"; start != ""; {
		page := readPage(start, 2)
		require.NotEmpty(t, page.Accounts)
		maps.Copy(paged, page.Accounts)
		start = page.Next
	}
	require.Equal(t, all.Accounts, paged)
}

func TestAccountRangeResolvesCommittedBlockTags(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	start := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf55")

	var latestExecuted uint64
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		var err error
		latestExecuted, err = stages.GetStageProgress(tx, stages.Execution)
		return err
	}))
	blockNumbers := map[rpc.BlockNumber]uint64{
		rpc.FinalizedBlockNumber:      1,
		rpc.SafeBlockNumber:           3,
		rpc.LatestExecutedBlockNumber: latestExecuted,
	}
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		finalizedHash, err := rawdb.ReadCanonicalHash(tx, blockNumbers[rpc.FinalizedBlockNumber])
		if err != nil {
			return err
		}
		safeHash, err := rawdb.ReadCanonicalHash(tx, blockNumbers[rpc.SafeBlockNumber])
		if err != nil {
			return err
		}
		rawdb.WriteForkchoiceFinalized(tx, finalizedHash)
		rawdb.WriteForkchoiceSafe(tx, safeHash)
		return nil
	}))

	for tag, blockNumber := range blockNumbers {
		t.Run(tag.String(), func(t *testing.T) {
			want, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(blockNumber)), start[:], 10, true, true, nil)
			require.NoError(t, err)

			got, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHashWithNumber(tag), start[:], 10, true, true, nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}

	t.Run("latest resolves to execution head", func(t *testing.T) {
		latestTag := rpc.LatestBlockNumber
		byTag, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &latestTag}, start[:], 10, true, true, nil)
		require.NoError(t, err)

		concreteNum := rpc.BlockNumber(latestExecuted)
		byNumber, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &concreteNum}, start[:], 10, true, true, nil)
		require.NoError(t, err)

		require.Equal(t, byNumber, byTag)
	})

	t.Run("pending tag is rejected", func(t *testing.T) {
		pendingTag := rpc.PendingBlockNumber
		_, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &pendingTag}, start[:], 10, true, true, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "pending block not supported")
	})

	t.Run("earliest tag returns genesis state root", func(t *testing.T) {
		earliestTag := rpc.EarliestBlockNumber
		result, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &earliestTag}, start[:], 10, true, true, nil)
		require.NoError(t, err)

		tx, err := m.DB.BeginTemporalRo(m.Ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		genesis, err := m.BlockReader.HeaderByNumber(m.Ctx, tx, 0)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("%x", genesis.Root), result.Root)
	})
}

// TestAccountRange_UsesCommittedBlockResolution pins that AccountRange resolves
// block tags against committed state, not the block overlay. With the overlay
// head one past the MDBX-committed chain, "latest" must resolve to the committed
// head — the overlay-only block has no committed state for NewDumper.
func TestAccountRange_UsesCommittedBlockResolution(t *testing.T) {
	t.Parallel()
	base, m, _ := newOverlayAheadTestAPI(t)
	api := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
	addr := common.HexToAddress("0x0100000000000000000000000000000000000000")

	latestTag := rpc.LatestBlockNumber
	result, err := api.AccountRange(m.Ctx, rpc.BlockNumberOrHash{BlockNumber: &latestTag}, addr[:], 10, true, true, nil)
	require.NoError(t, err)

	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	committedHead, err := m.BlockReader.HeaderByNumber(m.Ctx, tx, overlayRaceChainSize)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", committedHead.Root), result.Root,
		"must resolve to the committed head, not the overlay-only block")
}

func TestGetModifiedAccountsByNumber(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)

	t.Run("correct input", func(t *testing.T) {
		n, n2 := rpc.BlockNumber(1), rpc.BlockNumber(2)
		result, err := api.GetModifiedAccountsByNumber(m.Ctx, n, &n2)
		require.NoError(t, err)
		require.Len(t, result, 3)
		// block 2 sends ETH to theAddr{1} — verify it appears in the result
		require.Contains(t, result, common.Address{1})

		n, n2 = rpc.BlockNumber(5), rpc.BlockNumber(8)
		result, err = api.GetModifiedAccountsByNumber(m.Ctx, n, &n2)
		require.NoError(t, err)
		require.Len(t, result, 37)

		n, n2 = rpc.BlockNumber(0), rpc.BlockNumber(10)
		result, err = api.GetModifiedAccountsByNumber(m.Ctx, n, &n2)
		require.NoError(t, err)
		require.Len(t, result, 40)

		// nil second param: returns accounts modified exactly in block startNum (Geth semantics)
		n = rpc.BlockNumber(0)
		result, err = api.GetModifiedAccountsByNumber(m.Ctx, n, nil)
		require.NoError(t, err)
		require.Len(t, result, 3)

		n2 = rpc.BlockNumber(12)
		result, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.BlockNumber(11), &n2)
		require.NoError(t, err)
		require.NotEmpty(t, result)
		_, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.BlockNumber(11), nil)
		require.NoError(t, err)
	})
	t.Run("storage-only modified contracts", func(t *testing.T) {
		// Block 8 (i=7) executes a token.Transfer which writes to the ERC20 balances
		// mapping in storage, but does NOT change the contract's balance/nonce/code.
		// Without the StorageDomain pass the contract would be invisible to this API.
		// The token contract was deployed in block 7 and is known from the AccountRange test.
		tokenContract := common.HexToAddress("0x920fd5070602feaea2e251e9e7238b6c376bcae5")
		n, n2 := rpc.BlockNumber(7), rpc.BlockNumber(8)
		result, err := api.GetModifiedAccountsByNumber(m.Ctx, n, &n2)
		require.NoError(t, err)
		require.Contains(t, result, tokenContract, "storage-only modified contract must be included")
	})
	t.Run("invalid input", func(t *testing.T) {
		n := rpc.BlockNumber(1_000_000)
		_, err := api.GetModifiedAccountsByNumber(m.Ctx, n, nil)
		require.Error(t, err)

		n = rpc.BlockNumber(11)
		_, err = api.GetModifiedAccountsByNumber(m.Ctx, n, &n)
		require.Error(t, err)

		// end block beyond latest is an error (Geth semantics)
		n2 := rpc.BlockNumber(77)
		_, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.BlockNumber(11), &n2)
		require.Error(t, err)
	})
	t.Run("block tags", func(t *testing.T) {
		latest := rpc.LatestBlockNumber
		earliest := rpc.EarliestBlockNumber

		result, err := api.GetModifiedAccountsByNumber(m.Ctx, latest, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result)

		result, err = api.GetModifiedAccountsByNumber(m.Ctx, earliest, &latest)
		require.NoError(t, err)
		require.NotEmpty(t, result)

		n := rpc.BlockNumber(11)
		result, err = api.GetModifiedAccountsByNumber(m.Ctx, n, &latest)
		require.NoError(t, err)
		require.NotEmpty(t, result)

		result, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.PendingBlockNumber, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result)

		_, err = api.GetModifiedAccountsByNumber(m.Ctx, latest, &earliest)
		require.Error(t, err)

		result, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.SafeBlockNumber, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result)

		result, err = api.GetModifiedAccountsByNumber(m.Ctx, rpc.FinalizedBlockNumber, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result)
	})

	t.Run("pending tag uses committed view", func(t *testing.T) {
		ff := rpchelper.New(t.Context(), rpchelper.FiltersConfig{}, nil, nil, nil, func() {}, log.New(), nil)
		pendingBlock := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(100)}, nil)
		payload, err := rlp.EncodeToBytes(pendingBlock)
		require.NoError(t, err)
		ff.HandlePendingBlock(&txpoolproto.OnPendingBlockReply{RplBlock: payload})

		baseWithFilters := NewBaseApi(ff, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
		apiWithFilters := NewPrivateDebugAPI(baseWithFilters, m.DB, nil, &rpccfg.DebugApiConfig{})

		result, err := apiWithFilters.GetModifiedAccountsByNumber(m.Ctx, rpc.PendingBlockNumber, nil)
		require.NoError(t, err)
		require.NotEmpty(t, result)
	})
}

func TestMapTxNum2BlockNum(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	if !m.HistoryV3 {
		t.Skip()
	}

	addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
	checkIter := func(t *testing.T, expectTxNums stream.U64, txNumsIter *rawdbv3.MapTxNum2BlockNumIter) {
		for expectTxNums.HasNext() {
			require.True(t, txNumsIter.HasNext())
			expectTxNum, _ := expectTxNums.Next()
			txNum, _, _, _, _, _, _ := txNumsIter.Next()
			require.Equal(t, expectTxNum, txNum)
		}
	}
	t.Run("descend", func(t *testing.T) {
		tx, err := m.DB.BeginTemporalRo(m.Ctx)
		require.NoError(t, err)
		defer tx.Rollback()

		txNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 1024, -1, order.Desc, kv.Unlim)
		require.NoError(t, err)
		txNumsIter := rawdbv3.TxNums2BlockNums(m.Ctx, tx, rawdbv3.TxNums, txNums, order.Desc)
		expectTxNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 1024, -1, order.Desc, kv.Unlim)
		require.NoError(t, err)
		checkIter(t, expectTxNums, txNumsIter)
	})
	t.Run("ascend", func(t *testing.T) {
		tx, err := m.DB.BeginTemporalRo(m.Ctx)
		require.NoError(t, err)
		defer tx.Rollback()

		txNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 0, 1024, order.Asc, kv.Unlim)
		require.NoError(t, err)
		txNumsIter := rawdbv3.TxNums2BlockNums(m.Ctx, tx, rawdbv3.TxNums, txNums, order.Desc)
		expectTxNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 0, 1024, order.Asc, kv.Unlim)
		require.NoError(t, err)
		checkIter(t, expectTxNums, txNumsIter)
	})
	t.Run("ascend limit", func(t *testing.T) {
		tx, err := m.DB.BeginTemporalRo(m.Ctx)
		require.NoError(t, err)
		defer tx.Rollback()

		txNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 0, 1024, order.Asc, 2)
		require.NoError(t, err)
		txNumsIter := rawdbv3.TxNums2BlockNums(m.Ctx, tx, rawdbv3.TxNums, txNums, order.Desc)
		expectTxNums, err := tx.IndexRange(kv.LogAddrIdx, addr[:], 0, 1024, order.Asc, 2)
		require.NoError(t, err)
		checkIter(t, expectTxNums, txNumsIter)
	})
}

func TestAccountAt(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)

	var blockHash0, blockHash1, blockHash3, blockHash7, blockHash10, blockHashNonExistent common.Hash
	_ = m.DB.View(m.Ctx, func(tx kv.Tx) error {
		blockHash0, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 0)
		blockHash1, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 1)
		blockHash3, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 3)
		blockHash7, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 7)
		blockHash10, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 10)
		blockHashNonExistent, _, _ = m.BlockReader.CanonicalHash(m.Ctx, tx, 20)
		_, _, _, _, _, _ = blockHash0, blockHash1, blockHash3, blockHash7, blockHash10, blockHashNonExistent
		return nil
	})

	addr := common.HexToAddress("0x537e697c7ab75a26f9ecf0ce810e3154dfcaaf44")
	contract := common.HexToAddress("0x71562b71999873db5b286df957af199ec94617f7")
	t.Run("addr", func(t *testing.T) {
		require := require.New(t)
		results, err := api.AccountAt(m.Ctx, blockHash0, 0, addr)
		require.NoError(err)
		require.Equal(0, int(results.Nonce))

		results, err = api.AccountAt(m.Ctx, blockHash1, 0, addr)
		require.NoError(err)
		require.Equal(0, int(results.Nonce))

		results, err = api.AccountAt(m.Ctx, blockHash10, 0, addr)
		require.NoError(err)
		require.Equal(1, int(results.Nonce))

		// block 20 doesn't exist in the chain
		results, err = api.AccountAt(m.Ctx, blockHashNonExistent, 0, addr)
		require.NoError(err)
		require.Nil(results)
	})
	t.Run("contract", func(t *testing.T) {
		require := require.New(t)

		// check contract with more nonces
		results, err := api.AccountAt(m.Ctx, blockHash10, 0, contract)
		require.NoError(err)
		require.Equal(38, int(results.Nonce))

		// and in the middle of block
		results, err = api.AccountAt(m.Ctx, blockHash10, 1, contract)
		require.NoError(err)
		require.Equal(39, int(results.Nonce))
		require.Equal(crypto.Keccak256Hash(results.Code), results.CodeHash)
	})
	t.Run("code matches code hash", func(t *testing.T) {
		tokenContract := common.HexToAddress("0x920fd5070602feaea2e251e9e7238b6c376bcae5")
		result, err := api.AccountAt(m.Ctx, blockHash7, 1, tokenContract)
		require.NoError(t, err)
		require.NotEmpty(t, result.Code)
		require.Equal(t, crypto.Keccak256Hash(result.Code), result.CodeHash)
	})
	t.Run("large transaction index", func(t *testing.T) {
		result, err := api.AccountAt(m.Ctx, blockHash10, 1024, contract)
		var invalidParams *rpc.InvalidParamsError
		require.ErrorAs(t, err, &invalidParams)
		require.Nil(t, result)
	})
	t.Run("not existing addr", func(t *testing.T) {
		require := require.New(t)
		results, err := api.AccountAt(m.Ctx, blockHash10, 0, common.HexToAddress("0x1234"))
		require.NoError(err)
		require.Equal(0, int(results.Nonce))
	})
}

func TestAccountInfoAt(t *testing.T) {
	m, key, sender := fundedBankGenesis(t, chain.TestChainBerlinConfig)
	miner := common.Address{0xaa}
	contract := types.CreateAddress(sender, 1)
	initCode := program.New().ReturnData([]byte{byte(vm.STOP)}).Bytes()
	blocks, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		if i != 0 {
			return
		}
		block.SetCoinbase(miner)
		for _, txn := range []types.Transaction{
			types.NewTransaction(0, miner, uint256.NewInt(1), 21_000, nil, nil),
			types.NewContractCreation(1, uint256.NewInt(7), 100_000, nil, initCode),
		} {
			signed, err := types.SignTx(txn, *types.LatestSignerForChainID(nil), key)
			require.NoError(t, err)
			block.AddTx(signed)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(blocks))

	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(newDebugApiForTest(m))))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() { client.Close(); server.Stop() })
	call := func(block, index any, address common.Address) json.RawMessage {
		t.Helper()
		var raw json.RawMessage
		require.NoError(t, client.Call(&raw, "debug_accountInfoAt", block, index, address))
		return raw
	}

	hash := blocks.Blocks[0].Hash()
	require.JSONEq(t, `{"balance":"0x0","nonce":"0x0","code":"0x"}`, string(call(hash, 0, contract)))
	require.JSONEq(t, `{"balance":"0x7","nonce":"0x1","code":"0x00"}`, string(call("0x1", "0x1", contract)))
	var senderInfo AccountInfo
	require.NoError(t, json.Unmarshal(call(hash, 0, sender), &senderInfo))
	require.EqualValues(t, 1, senderInfo.Nonce)
	require.JSONEq(t, `{"balance":"0x1","nonce":"0x0","code":"0x"}`, string(call(hash, 1, miner)), "the block reward comes after the last user transaction")

	for _, tc := range []struct {
		block any
		index any
	}{
		{hash, 2}, {hash, "0xffffffffffffffff"}, {hash, -1}, {"latest", 0},
	} {
		var rpcErr rpc.Error
		err := client.Call(new(AccountInfo), "debug_accountInfoAt", tc.block, tc.index, sender)
		require.ErrorAs(t, err, &rpcErr)
		require.Equal(t, -32602, rpcErr.ErrorCode())
	}
}

func TestAccountAtKeepsCodeAfterLaterWrites(t *testing.T) {
	m, _, contractAddr, _ := chainWithDeployedContract(t)
	api := NewPrivateDebugAPI(newBaseApiReadingCodeFromTx(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	var blockHash common.Hash
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		var err error
		blockHash, _, err = m.BlockReader.CanonicalHash(m.Ctx, tx, 3)
		return err
	}))

	result, err := api.AccountAt(m.Ctx, blockHash, 0, contractAddr)
	require.NoError(t, err)
	require.NotEmpty(t, result.Code)

	overwriteFreedCodePages(t, m)
	require.Equal(t, result.CodeHash, crypto.Keccak256Hash(result.Code))
}

func TestGetBadBlocks(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: 5000000})
	ctx := context.Background()

	require := require.New(t)
	testKey, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	testAddr := crypto.PubkeyToAddress(testKey.PublicKey)

	mustSign := func(tx types.Transaction, s types.Signer) types.Transaction {
		r, err := types.SignTx(tx, s, testKey)
		require.NoError(err)
		return r
	}

	tx, err := m.DB.BeginRw(ctx)
	if err != nil {
		t.Errorf("could not begin read write transaction: %s", err)
	}
	defer tx.Rollback()

	putBlock := func(number uint64, extra ...types.Transaction) common.Hash {
		// prepare db so it works with our test
		signer1 := types.MakeSigner(chainspec.Mainnet.Config, number, number-1)
		body := &types.Body{
			Transactions: []types.Transaction{
				mustSign(types.NewTransaction(number, testAddr, &u256.Num1, 1, &u256.Num1, nil), *signer1),
				mustSign(types.NewTransaction(number+1, testAddr, &u256.Num1, 2, &u256.Num1, nil), *signer1),
			},
			Uncles: []*types.Header{{Extra: []byte("test header")}},
		}
		body.Transactions = append(body.Transactions, extra...)

		header := &types.Header{Number: *uint256.NewInt(number)}
		require.NoError(rawdb.WriteCanonicalHash(tx, header.Hash(), number))
		require.NoError(rawdb.WriteHeader(tx, header))
		require.NoError(rawdb.WriteBody(tx, header.Hash(), number, body))

		return header.Hash()
	}

	number := *rawdb.ReadCurrentBlockNumber(tx)

	// put some blocks
	i := number
	for i <= number+6 {
		putBlock(i)
		i++
	}
	hash1 := putBlock(i)
	hash2 := putBlock(i + 1)
	var keys types.FrameNonceKeys
	require.NoError(rlp.DecodeBytes([]byte{0xc2, 1, 2}, &keys))
	hash3 := putBlock(i+2, &types.FrameTransaction{
		NonceKeys: keys,
		Frames:    []types.Frame{{Mode: types.FrameSender}},
	})
	hash4 := putBlock(i + 3)
	require.NoError(rawdb.TruncateCanonicalHash(tx, i, true)) // trim since i

	require.NoError(tx.Commit())

	// Reset the global bad block cache so it reads only from this test's DB
	tx2, err := m.DB.BeginRo(ctx)
	require.NoError(err)
	defer tx2.Rollback()
	require.NoError(rawdb.ResetBadBlockCache(tx2, 100))
	tx2.Rollback()

	data, err := api.GetBadBlocks(ctx)
	require.NoError(err)

	require.Len(data, 4)
	require.Equal(data[0]["hash"], hash4)
	require.Equal(data[1]["hash"], hash3)
	require.Equal(data[2]["hash"], hash2)
	require.Equal(data[3]["hash"], hash1)

	encoded, err := json.Marshal(data)
	require.NoError(err)
	require.Contains(string(encoded), `"nonceKeys":["0x01","0x02"]`)
}

func TestGetRawTransaction(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: 5000000})
	ctx := context.Background()

	require := require.New(t)
	tx, err := m.DB.BeginRw(ctx)
	if err != nil {
		t.Errorf("could not begin read transaction: %s", err)
	}
	defer tx.Rollback()
	number := *rawdb.ReadCurrentBlockNumber(tx)
	require.NoError(tx.Commit())

	if number < 1 {
		t.Error("TestSentry doesn't have enough blocks for this test")
	}
	testedOnce := false
	for i := range number {
		tx, err := m.DB.BeginRo(ctx)
		require.NoError(err)
		defer tx.Rollback() //nolint:gocritic
		block, err := api._blockReader.BlockByNumber(ctx, tx, i)
		require.NoError(err)
		txns := block.Transactions()

		for _, txn := range txns {
			// Get the first txn
			txnBinary := bytes.Buffer{}
			err = txn.MarshalBinary(&txnBinary)
			require.NoError(err)
			data, err := api.GetRawTransaction(ctx, txn.Hash())
			require.NoError(err)
			require.NotEmpty(data)
			require.Equal([]byte(data), txnBinary.Bytes())
			testedOnce = true
		}
	}
	require.True(testedOnce, "Test flow didn't touch the target flow")
}

func TestGetRawReceipts(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{GasCap: 5000000})
	ctx := context.Background()

	require := require.New(t)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(err)
	defer tx.Rollback()
	number := *rawdb.ReadCurrentBlockNumber(tx)

	testedNonEmpty := false
	for i := uint64(0); i <= number; i++ {
		block, err := api.blockByNumberWithSenders(ctx, api.filters.WithOverlay(tx), i)
		require.NoError(err)
		receipts, err := api.getReceipts(ctx, tx, block)
		require.NoError(err)
		expected := make([]hexutil.Bytes, len(receipts))
		for j, receipt := range receipts {
			b, err := receipt.MarshalBinary()
			require.NoError(err)
			expected[j] = b
		}

		raw, err := api.GetRawReceipts(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(i)))
		require.NoError(err)
		require.Equal(expected, raw)
		if len(raw) > 0 {
			testedNonEmpty = true
		}
	}
	require.True(testedNonEmpty, "test chain has no receipts")
}

// TestGetRawTransactions checks debug_getRawTransactions on every block of the test chain, by number and by hash, cold
// and cached, against eth_getRawTransactionByBlockNumberAndIndex and the transaction hashes; and its answer for an
// empty, an unknown and a non-canonical block.
func TestGetRawTransactions(t *testing.T) {
	m, chain, orphaned := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiForTest(m)
	server := rpc.NewServer(50, false, false, true, log.New(), 100)
	require.NoError(t, server.RegisterName("eth", EthAPI(newEthApiForTest(base, m.DB, nil, nil))))
	require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{}))))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(func() { client.Close(); server.Stop() })
	call := func(selector any) json.RawMessage {
		var raw json.RawMessage
		require.NoError(t, client.Call(&raw, "debug_getRawTransactions", selector))
		return raw
	}

	withTxs := 0
	for range 2 {
		for _, b := range chain.Blocks {
			var byNumber, byHash []hexutil.Bytes
			require.NoError(t, json.Unmarshal(call(hexutil.Uint64(b.NumberU64())), &byNumber))
			require.NoError(t, json.Unmarshal(call(b.Hash()), &byHash))
			require.NotNil(t, byNumber, "block %d", b.NumberU64())
			require.Equal(t, byNumber, byHash)
			require.Len(t, byNumber, len(b.Transactions()))
			for i, txn := range b.Transactions() {
				var single hexutil.Bytes
				require.NoError(t, client.Call(&single, "eth_getRawTransactionByBlockNumberAndIndex", hexutil.Uint64(b.NumberU64()), hexutil.Uint(i)))
				require.Equal(t, single, byNumber[i])
				require.Equal(t, txn.Hash(), crypto.Keccak256Hash(byNumber[i]))
			}
			if len(byNumber) > 0 {
				withTxs++
			}
		}
	}
	require.NotZero(t, withTxs)
	require.JSONEq(t, "[]", string(call(hexutil.Uint64(0))))
	require.JSONEq(t, "null", string(call(hexutil.Uint64(chain.TopBlock.NumberU64()+1))))
	require.JSONEq(t, "null", string(call(common.Hash{0x01})))

	// A stored block that is not canonical is found by its hash, as debug_getRawBlock finds it. The side chain has
	// no transactions, so the answer is [], not null.
	side := orphaned[0].TopBlock
	var rawBlock hexutil.Bytes
	require.NoError(t, client.Call(&rawBlock, "debug_getRawBlock", side.Hash()))
	require.NotEmpty(t, rawBlock)
	require.Empty(t, side.Transactions())
	require.JSONEq(t, "[]", string(call(side.Hash())))

	// Selectors that are refused are refused as debug_getRawBlock refuses them.
	for name, params := range map[string][]any{
		"canonical only":   {map[string]any{"blockHash": side.Hash(), "requireCanonical": true}},
		"malformed":        {"foo"},
		"missing selector": {},
	} {
		var got, want json.RawMessage
		gotErr := client.Call(&got, "debug_getRawTransactions", params...)
		wantErr := client.Call(&want, "debug_getRawBlock", params...)
		require.Error(t, wantErr, name)
		require.EqualError(t, gotErr, wantErr.Error(), name)
	}
}

// TestGetRawTransactionsTypedTransactions checks that debug_getRawTransactions gives every transaction type in its
// EIP-2718 form, a blob transaction without its sidecar, as eth_getRawTransactionByBlockHashAndIndex gives it.
func TestGetRawTransactionsTypedTransactions(t *testing.T) {
	m, bankKey, bank := fundedBankGenesis(t, chain.TestChainOsakaConfig)
	authorityKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	chainID := *uint256.MustFromBig(m.ChainConfig.ChainID.ToBig())
	to := common.Address{0x30}
	fee := *uint256.NewInt(1_000_000_000_000)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		commonTx := func() types.CommonTx { return types.CommonTx{Nonce: b.TxNonce(bank), GasLimit: 100_000, To: &to} }
		dynamicFee := func() types.DynamicFeeTransaction {
			return types.DynamicFeeTransaction{CommonTx: commonTx(), ChainID: chainID, TipCap: fee, FeeCap: fee}
		}
		auth, err := types.SignAuthorization(authorityKey, chainID, to, 0)
		require.NoError(t, err)
		for _, txn := range []func() types.Transaction{
			func() types.Transaction { return &types.LegacyTx{CommonTx: commonTx(), GasPrice: fee} },
			func() types.Transaction {
				return &types.AccessListTx{LegacyTx: types.LegacyTx{CommonTx: commonTx(), GasPrice: fee}, ChainID: chainID}
			},
			func() types.Transaction { tx := dynamicFee(); return &tx },
			func() types.Transaction {
				return &types.BlobTx{DynamicFeeTransaction: dynamicFee(), MaxFeePerBlobGas: fee, BlobVersionedHashes: []common.Hash{{0x01}}}
			},
			func() types.Transaction {
				return &types.SetCodeTransaction{DynamicFeeTransaction: dynamicFee(), Authorizations: []types.Authorization{auth}}
			},
		} {
			signed, err := types.SignTx(txn(), *signer, bankKey)
			require.NoError(t, err)
			b.AddTx(signed)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	block := pack.TopBlock
	require.Len(t, block.Transactions(), 5)

	base := newBaseApiForTest(m)
	api := NewPrivateDebugAPI(base, m.DB, nil, &rpccfg.DebugApiConfig{})
	eth := newEthApiForTest(base, m.DB, nil, nil)
	raw, err := api.GetRawTransactions(m.Ctx, rpc.BlockNumberOrHashWithHash(block.Hash(), true))
	require.NoError(t, err)
	require.Len(t, raw, 5)
	for i, txn := range block.Transactions() {
		if txn.Type() == types.LegacyTxType {
			require.GreaterOrEqual(t, raw[i][0], byte(0xc0), "a legacy transaction is an RLP list")
		} else {
			require.Equal(t, txn.Type(), raw[i][0], "transaction %d starts with its type", i)
		}
		require.Equal(t, txn.Hash(), crypto.Keccak256Hash(raw[i]))
		single, err := eth.GetRawTransactionByBlockHashAndIndex(m.Ctx, block.Hash(), hexutil.Uint(i))
		require.NoError(t, err)
		require.Equal(t, single, raw[i])
	}
}

func TestExecutionWitness(t *testing.T) {
	previousAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true // stateless verification of every witness runs only under assert
	// Enable historical commitment schema so the test aggregator maintains per-block history.
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() {
		statecfg.Schema = previousSchema
		dbg.AssertEnabled = previousAssert
	})

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newDebugApiForTest(m)
	ctx := context.Background()

	// Write the DB flag so that debug_executionWitness accepts the request.
	err := m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	})
	require.NoError(t, err)

	// Get the latest block number
	var latestBlockNum uint64
	err = m.DB.View(ctx, func(tx kv.Tx) error {
		latestBlockNum, _ = stages.GetStageProgress(tx, stages.Execution)
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, latestBlockNum, uint64(0), "test chain should have at least one block")
	t.Run("genesis block", func(t *testing.T) {
		// Note: commitment history starts from 1 in this test suite
		blockNum := rpc.BlockNumber(0)
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNum}, nil)

		require.NoError(t, err)
		require.NotNil(t, result)
		require.NotNil(t, result.State, "State should not be nil")
		require.NotNil(t, result.Codes, "Codes should not be nil")

		t.Logf("Genesis: %d state nodes, %d codes",
			len(result.State), len(result.Codes))
	})

	t.Run("by block number", func(t *testing.T) {
		// Test with block number 1
		blockNum := rpc.BlockNumber(1)
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNum}, nil)

		require.NoError(t, err)
		require.NotNil(t, result)
		require.NotNil(t, result.State, "State should not be nil")
		require.NotNil(t, result.Keys, "Keys must be populated with accessed address/slot preimages")
		for i, k := range result.Keys {
			require.Contains(t, []int{20, 32}, len(k), "key %d must be a 20B address or 32B slot preimage", i)
			if i > 0 {
				require.Negative(t, bytes.Compare(result.Keys[i-1], k), "keys must be sorted and deduplicated")
			}
		}
		if len(result.Headers) > 0 {
			require.Contains(t, result.headerByNumber, uint64(0), "parent header (block 0) must be present in lookup map when Headers is non-empty")
		}
	})

	t.Run("by block hash", func(t *testing.T) {
		var blockHash common.Hash
		err := m.DB.View(ctx, func(tx kv.Tx) error {
			blockHash, _, _ = m.BlockReader.CanonicalHash(ctx, tx, 1)
			return nil
		})
		require.NoError(t, err)

		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockHash: &blockHash}, nil)

		require.NoError(t, err)
		require.NotNil(t, result)
	})

	t.Run("multiple blocks", func(t *testing.T) {
		for blockNum := uint64(1); blockNum <= latestBlockNum; blockNum++ {
			bn := rpc.BlockNumber(blockNum)
			result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)

			require.NoError(t, err, "ExecutionWitness failed for block %d", blockNum)
			require.NotNil(t, result, "Result should not be nil for block %d", blockNum)
			require.NotNil(t, result.State, "State should not be nil for block %d", blockNum)
		}
	})

	t.Run("latest block", func(t *testing.T) {
		blockNum := rpc.LatestBlockNumber
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNum}, nil)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.NotNil(t, result.State, "State should not be nil")
	})

	// Guards the buildWitnessResult seam: the append-vs-sort tail must produce a stable,
	// fully sorted State so a byte-identical witness comes out on every build.
	t.Run("result bytes stable and sorted", func(t *testing.T) {
		for blockNum := uint64(1); blockNum <= latestBlockNum; blockNum++ {
			bn := rpc.BlockNumber(blockNum)
			first, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
			require.NoError(t, err, "block %d", blockNum)
			for i := 1; i < len(first.State); i++ {
				require.LessOrEqual(t, bytes.Compare(first.State[i-1], first.State[i]), 0,
					"block %d State must be sorted ascending", blockNum)
			}
			firstBytes, err := json.Marshal(first)
			require.NoError(t, err)

			second, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
			require.NoError(t, err, "block %d", blockNum)
			secondBytes, err := json.Marshal(second)
			require.NoError(t, err)

			require.Equal(t, firstBytes, secondBytes, "block %d witness bytes must be deterministic", blockNum)
		}
	})

	t.Run("non-existent block", func(t *testing.T) {
		// Very high block number that doesn't exist
		blockNum := rpc.BlockNumber(999999999)
		_, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNum}, nil)
		require.Error(t, err, "should error for non-existent block")
	})
}

// TestExecutionWitnessCacheServe pins the Task 2 serve hook: a legacy request for a
// cached (num, hash) returns the stored pointer, while canonical requests, empty-cache
// misses, and the nil-cache path all fall through to the unchanged on-demand build.
func TestExecutionWitnessCacheServe(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() {
		statecfg.Schema = previousSchema
	})

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	ctx := context.Background()

	err := m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	})
	require.NoError(t, err)

	var block1Hash common.Hash
	err = m.DB.View(ctx, func(tx kv.Tx) error {
		block1Hash, _, err = m.BlockReader.CanonicalHash(ctx, tx, 1)
		return err
	})
	require.NoError(t, err)

	bn := rpc.BlockNumber(1)
	sentinel := &ExecutionWitnessResult{State: []hexutil.Bytes{{0xde, 0xad, 0xbe, 0xef}}}

	t.Run("legacy hit returns cached pointer", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, false, false)
		cache.Add(block1Hash, sentinel)
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		hitBefore := witnessCacheHitCounter.GetValueUint64()
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
		require.NoError(t, err)
		require.Same(t, sentinel, result, "legacy request must serve the cached pointer")
		require.Equal(t, uint64(1), witnessCacheHitCounter.GetValueUint64()-hitBefore, "a hit increments the hit counter once")
	})

	t.Run("canonical request bypasses the cache", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, false, false)
		cache.Add(block1Hash, sentinel)
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		canonical := "canonical"
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, &canonical)
		require.NoError(t, err)
		require.NotSame(t, sentinel, result, "canonical request must never serve the legacy cache")
		require.NotNil(t, result.State, "canonical request must build a real witness on demand")
	})

	t.Run("empty-cache miss falls through to on-demand", func(t *testing.T) {
		api.witnessCache = newWitnessResultCache(96, 0, false, false)
		t.Cleanup(func() { api.witnessCache = nil })

		missBefore := witnessCacheMissCounter.GetValueUint64()
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
		require.NoError(t, err)
		require.NotSame(t, sentinel, result)
		require.NotNil(t, result.State, "miss must build a real witness on demand")
		require.Equal(t, uint64(1), witnessCacheMissCounter.GetValueUint64()-missBefore, "a miss increments the miss counter once")
	})

	t.Run("legacy miss joins the running build", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, false, false)
		registerFinishedBuild(cache, block1Hash, sentinel)
		api.witnessCache = cache
		t.Cleanup(func() { api.witnessCache = nil })

		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
		require.NoError(t, err)
		require.Same(t, sentinel, result, "a legacy miss must take the running build's result, not build again")
	})

	t.Run("shared build survives its caller's cancellation", func(t *testing.T) {
		cache := newWitnessResultCache(96, 0, false, false)
		reqCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		tx, err := api.db.BeginTemporalRo(reqCtx)
		require.NoError(t, err)
		defer tx.Rollback()
		info, err := api.resolveWitnessBlock(reqCtx, tx, rpc.BlockNumberOrHash{BlockNumber: &bn})
		require.NoError(t, err)
		cancel()

		result, err := cache.buildOnce(reqCtx, block1Hash, func(ctx context.Context) (*ExecutionWitnessResult, error) {
			return api.buildWitnessResult(ctx, tx, nil, info, witnessModeLegacy)
		}, nil)
		require.NoError(t, err, "a canceled caller must not fail the build its waiters share")
		require.NotEmpty(t, result.State)
	})

	t.Run("nil cache path unaffected", func(t *testing.T) {
		api.witnessCache = nil
		result, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil)
		require.NoError(t, err)
		require.NotSame(t, sentinel, result)
		require.NotNil(t, result.State)
	})
}

// mockEthBackend implements privateapi.EthBackend for testing
type mockEthBackend struct {
	setHeadCalled bool
	setHeadBlock  uint64
	setHeadErr    error
}

var _ privateapi.EthBackend = (*mockEthBackend)(nil) // compile-time interface check

func (m *mockEthBackend) Etherbase() (common.Address, error) {
	return common.Address{}, nil
}

func (m *mockEthBackend) NetVersion() (uint64, error) {
	return 1, nil
}

func (m *mockEthBackend) NetPeerCount() (uint64, error) {
	return 0, nil
}

func (m *mockEthBackend) NodesInfo(limit int) (*remoteproto.NodesInfoReply, error) {
	return &remoteproto.NodesInfoReply{}, nil
}

func (m *mockEthBackend) Peers(ctx context.Context) (*remoteproto.PeersReply, error) {
	return &remoteproto.PeersReply{}, nil
}

func (m *mockEthBackend) AddPeer(ctx context.Context, req *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	return &remoteproto.AddPeerReply{}, nil
}

func (m *mockEthBackend) RemovePeer(ctx context.Context, req *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	return &remoteproto.RemovePeerReply{}, nil
}

func (m *mockEthBackend) AddTrustedPeer(ctx context.Context, url *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	return nil, nil
}

func (m *mockEthBackend) RemoveTrustedPeer(ctx context.Context, url *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	return nil, nil
}

func (m *mockEthBackend) SetHead(ctx context.Context, targetBlock uint64) error {
	m.setHeadCalled = true
	m.setHeadBlock = targetBlock
	return m.setHeadErr
}

// TestSetHead tests debug_setHead RPC validation.
func TestSetHead(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := m.Ctx
	logger := log.New()

	// Determine the canonical head of the test chain.
	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	head, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	roTx.Rollback()
	require.Greater(t, head, uint64(1), "test chain must have at least 2 blocks")

	makeAPIWithBase := func(m *execmoduletester.ExecModuleTester, base *BaseAPI, mock *mockEthBackend) *DebugAPIImpl {
		backendServer := privateapi.NewEthBackendServer(m.Ctx, mock, m.DB, m.Notifications, m.BlockReader, logger, builder.NewLatestBlockBuiltStore(), m.ChainConfig)
		backendClient := direct.NewEthBackendClientDirect(backendServer)
		backend := rpcservices.NewRemoteBackend(backendClient, m.DB, m.BlockReader)
		return NewPrivateDebugAPI(base, m.DB, backend, &rpccfg.DebugApiConfig{})
	}
	makeAPI := func(mock *mockEthBackend) *DebugAPIImpl {
		return makeAPIWithBase(m, newBaseApiForTest(m), mock)
	}

	// Rewinding one block below the current head is the simplest valid rewind.
	t.Run("set head one below current", func(t *testing.T) {
		mock := &mockEthBackend{}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(head-1))
		require.NoError(t, err)
		require.True(t, mock.setHeadCalled)
		require.Equal(t, head-1, mock.setHeadBlock)
	})

	// We accept setting head to the current block as a harmless no-op; the backend receives
	// the call and can short-circuit internally.
	t.Run("set head to current block is allowed", func(t *testing.T) {
		mock := &mockEthBackend{}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(head))
		require.NoError(t, err)
		require.True(t, mock.setHeadCalled)
		require.Equal(t, head, mock.setHeadBlock)
	})

	// Setting head one beyond the current canonical head must be rejected before reaching the backend.
	t.Run("block exactly one past head is rejected", func(t *testing.T) {
		mock := &mockEthBackend{}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(head+1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "in the future")
		require.False(t, mock.setHeadCalled, "backend must not be called for a future block")
	})

	t.Run("overlay-only head is rejected", func(t *testing.T) {
		base, overlayTester, overlayHeader := newOverlayAheadTestAPI(t)
		mock := &mockEthBackend{}
		api := makeAPIWithBase(overlayTester, base, mock)

		err := api.SetHead(overlayTester.Ctx, hexutil.Uint64(overlayHeader.Number.Uint64()))
		require.ErrorContains(t, err, "in the future")
		require.False(t, mock.setHeadCalled, "backend must not be called for an uncommitted block")
	})

	// A far-future block number must be rejected.
	t.Run("far future block is rejected", func(t *testing.T) {
		mock := &mockEthBackend{}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(99999))
		require.Error(t, err)
		require.Contains(t, err.Error(), "in the future")
		require.False(t, mock.setHeadCalled, "backend must not be called for a future block")
	})

	// Backend errors must propagate unmodified to the caller.
	t.Run("backend error propagates", func(t *testing.T) {
		mock := &mockEthBackend{setHeadErr: fmt.Errorf("execution module is busy")}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(5))
		require.Error(t, err)
		require.Contains(t, err.Error(), "execution module is busy")
	})

	// Pruned blocks should be rejected by checkPruneHistory.
	// On a default test sentry there is no pruning configured, so we verify the
	// wiring by confirming that a low block passes validation.
	t.Run("low block passes when not pruned", func(t *testing.T) {
		mock := &mockEthBackend{}
		api := makeAPI(mock)
		err := api.SetHead(ctx, hexutil.Uint64(1))
		require.NoError(t, err)
		require.True(t, mock.setHeadCalled)
		require.Equal(t, uint64(1), mock.setHeadBlock)
	})
}

// TestSetHeadCanonicalCleanup verifies that ExecModule.SetHead properly cleans
// up canonical chain metadata after unwinding. Specifically it checks that:
//   - Canonical hashes above the target block are removed
//   - HeadHeaderHash is updated to match the target block
func TestSetHeadCanonicalCleanup(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := m.Ctx

	// Snapshot canonical state before the unwind.
	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	head, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Greater(t, head, uint64(2), "test chain must have at least 3 blocks")

	targetBlock := head - 2

	// Record canonical hashes that should be removed after unwind.
	staleHashes := make(map[uint64]common.Hash)
	for i := targetBlock + 1; i <= head; i++ {
		h, err := rawdb.ReadCanonicalHash(roTx, i)
		require.NoError(t, err)
		require.NotEqual(t, common.Hash{}, h, "block %d must have a canonical hash before unwind", i)
		staleHashes[i] = h
	}

	// Record the target block hash (should survive the unwind).
	targetHash, err := rawdb.ReadCanonicalHash(roTx, targetBlock)
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, targetHash)
	roTx.Rollback()

	// --- Perform the unwind ---
	err = m.ExecModule.SetHead(ctx, targetBlock)
	require.NoError(t, err)

	// --- Verify DB state after unwind ---
	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	// 1) Canonical hashes above targetBlock must be gone.
	for blockNum := range staleHashes {
		h, err := rawdb.ReadCanonicalHash(roTx, blockNum)
		require.NoError(t, err)
		require.Equal(t, common.Hash{}, h,
			"canonical hash at block %d should be removed after SetHead(%d)", blockNum, targetBlock)
	}

	// 2) The target block's canonical hash must still be intact.
	h, err := rawdb.ReadCanonicalHash(roTx, targetBlock)
	require.NoError(t, err)
	require.Equal(t, targetHash, h, "canonical hash at target block must survive the unwind")

	// 3) HeadHeaderHash must point to the target block.
	headHeaderHash := rawdb.ReadHeadHeaderHash(roTx)
	require.Equal(t, targetHash, headHeaderHash,
		"HeadHeaderHash should equal the target block hash after SetHead")

	// 4) rpchelper.GetLatestBlockNumber must return the target block, not the stale
	//    forkchoice head that pointed to the old (unwound) chain tip.
	latestBlock, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, targetBlock, latestBlock,
		"GetLatestBlockNumber should return targetBlock after SetHead, not the stale forkchoice head")

	// Record the original head hash (before unwind) for the FCU below.
	originalHeadHash := staleHashes[head]
	roTx.Rollback()

	// 5) A subsequent UpdateForkChoice back to the original head must succeed,
	//    proving that SetHead left the DB in a consistent state.
	receipt, err := m.ExecModule.UpdateForkChoice(ctx, originalHeadHash, originalHeadHash, originalHeadHash)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, receipt.Status,
		"UpdateForkChoice back to original head should succeed after SetHead")

	// Verify the chain is back at the original head.
	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	restoredHead, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, head, restoredHead, "chain head should be restored after UpdateForkChoice")
}

func TestCallRejectsTxIndexOutOfBlock(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	api, debugApi := newCallManyApisForTest(m)
	block := rpc.BlockNumberOrHashWithNumber(1)
	var invalidParams *rpc.InvalidParamsError
	for _, txIndex := range []int{-5, len(calls) + 1, 500} {
		stateCtx := StateContext{BlockNumber: block, TransactionIndex: &txIndex}
		t.Run(fmt.Sprintf("debug_traceCallMany/%d", txIndex), func(t *testing.T) {
			err := debugApi.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, jsonstream.New(&bytes.Buffer{}))
			require.ErrorAs(t, err, &invalidParams)
		})
		t.Run(fmt.Sprintf("eth_callMany/%d", txIndex), func(t *testing.T) {
			_, err := api.CallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, nil)
			require.ErrorAs(t, err, &invalidParams)
		})
		if txIndex < 0 {
			continue
		}
		t.Run(fmt.Sprintf("debug_traceCall/%d", txIndex), func(t *testing.T) {
			config := &tracersConfig.TraceConfig{TxIndex: new(hexutil.Uint(txIndex))}
			err := debugApi.TraceCall(m.Ctx, calls[0], &block, (*DebugTraceCallConfig)(config), jsonstream.New(&bytes.Buffer{}))
			require.ErrorAs(t, err, &invalidParams)
		})
	}

	txCount := len(calls)
	stateCtx := StateContext{BlockNumber: block, TransactionIndex: &txCount}
	_, err := api.CallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, nil)
	require.NoError(t, err)
	require.NoError(t, debugApi.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, jsonstream.New(&bytes.Buffer{})))
	config := &tracersConfig.TraceConfig{TxIndex: new(hexutil.Uint(txCount))}
	require.NoError(t, debugApi.TraceCall(m.Ctx, calls[0], &block, (*DebugTraceCallConfig)(config), jsonstream.New(&bytes.Buffer{})))

	t.Run("debug_traceCallMany/negative_index_without_bounds", func(t *testing.T) {
		require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
			return tx.Delete(kv.MaxTxNum, hexutil.EncodeTs(1))
		}))
		stateCtx := StateContext{BlockNumber: block, TransactionIndex: new(int(-2))}
		err := debugApi.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, jsonstream.New(&bytes.Buffer{}))
		require.ErrorAs(t, err, &invalidParams)
	})
}

func TestTraceCallSetupErrors(t *testing.T) {
	m, aheadHash := newHeaderAheadTester(t)
	var hash common.Hash
	require.NoError(t, m.DB.View(m.Ctx, func(tx kv.Tx) error {
		var err error
		hash, err = rawdb.ReadCanonicalHash(tx, 1)
		return err
	}))
	readErr := errors.New("test read failure")
	for _, tc := range []struct {
		name      string
		block     rpc.BlockNumberOrHash
		configure func(*BaseAPI)
		message   string
		cause     error
	}{
		{
			name: "unknown_block", block: rpc.BlockNumberOrHashWithNumber(overlayRaceChainSize + 2),
			message: "get block number: ",
		},
		{
			name: "not_executed", block: rpc.BlockNumberOrHashWithHash(aheadHash, true),
			message: "not executed",
		},
		{
			name: "reader_error", block: rpc.BlockNumberOrHashWithNumber(1),
			configure: func(api *BaseAPI) {
				api._txNumReader = api._txNumReader.WithCustomReadTxNumFunc(rejectTxNumsAboveIndex{err: readErr})
			},
			message: "create state reader: ", cause: readErr,
		},
		{
			name: "header_error", block: rpc.BlockNumberOrHashWithNumber(1),
			configure: func(api *BaseAPI) {
				api._blockReader = failHeaderReadBlockReader{FullBlockReader: api._blockReader, hash: hash, blockNumber: 1, err: readErr}
			},
			message: fmt.Sprintf("could not fetch header 1(%x): ", hash), cause: readErr,
		},
		{
			name: "missing_header", block: rpc.BlockNumberOrHashWithNumber(1),
			configure: func(api *BaseAPI) {
				api._blockReader = hideHeaderBlockReader{FullBlockReader: api._blockReader, blockNumber: 1}
			},
			message: fmt.Sprintf("block 1(%x) not found", hash),
		},
	} {
		for _, endpoint := range []string{"traceCall", "traceCallMany"} {
			t.Run(tc.name+"/"+endpoint, func(t *testing.T) {
				api := newDebugApiForTest(m)
				if tc.configure != nil {
					tc.configure(api.BaseAPI)
				}
				args := ethapi.CallArgs{From: &m.Address, To: &m.Address, Gas: new(hexutil.Uint64(100_000))}
				var output bytes.Buffer
				stream := jsonstream.New(&output)
				var err error
				if endpoint == "traceCall" {
					err = api.TraceCall(m.Ctx, args, &tc.block, nil, stream)
				} else {
					err = api.TraceCallMany(m.Ctx, []Bundle{{Transactions: []ethapi.CallArgs{args}}}, StateContext{BlockNumber: tc.block}, nil, stream)
				}
				require.ErrorContains(t, err, tc.message)
				if tc.cause != nil {
					require.ErrorIs(t, err, tc.cause)
				}
				if notExecuted, ok := errors.AsType[*rpchelper.BlockNotExecutedError](err); ok {
					require.EqualError(t, err, notExecuted.Error())
				}
				require.Empty(t, stream.Buffer())
				require.Empty(t, output.Bytes())
			})
		}
	}
}

func TestTraceCallRejectsTxIndexOutOfLatestBlock(t *testing.T) {
	m, _, calls := gasTracingTestChain(t)
	_, debugApi := newCallManyApisForTest(m)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	var invalidParams *rpc.InvalidParamsError
	for _, txIndex := range []int{-5, 500} {
		stateCtx := StateContext{BlockNumber: latest, TransactionIndex: &txIndex}
		err := debugApi.TraceCallMany(m.Ctx, []Bundle{{Transactions: calls}}, stateCtx, nil, jsonstream.New(&bytes.Buffer{}))
		require.ErrorAs(t, err, &invalidParams, "debug_traceCallMany %d", txIndex)
	}
	config := &tracersConfig.TraceConfig{TxIndex: new(hexutil.Uint(500))}
	err := debugApi.TraceCall(m.Ctx, calls[0], &latest, (*DebugTraceCallConfig)(config), jsonstream.New(&bytes.Buffer{}))
	require.ErrorAs(t, err, &invalidParams)
}

// An explicit transaction index selects the state before that transaction, also in the head block.
func TestTraceCallTxIndexSelectsPreStateAtHead(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(key.PublicKey)
	contract := common.HexToAddress("0x00000000000000000000000000000000c0ffee20")
	// With calldata: SSTORE(0, CALLDATALOAD(0)). Always: return SLOAD(0).
	code := []byte{
		byte(vm.CALLDATASIZE), byte(vm.ISZERO), byte(vm.PUSH1), 0x0B, byte(vm.JUMPI),
		byte(vm.PUSH1), 0x00, byte(vm.CALLDATALOAD), byte(vm.PUSH1), 0x00, byte(vm.SSTORE),
		byte(vm.JUMPDEST), byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	word := func(v uint64) hexutil.Bytes { return common.LeftPadBytes(new(big.Int).SetUint64(v).Bytes(), 32) }
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainOsakaConfig,
		Alloc: types.GenesisAlloc{
			bank:     {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
			contract: {Balance: new(big.Int), Code: code},
		},
	}), execmoduletester.WithKey(key))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	chainPack, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i > 0 {
			return
		}
		for _, v := range []uint64{1, 2} {
			txn, err := types.SignTx(&types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: b.TxNonce(bank), To: &contract, GasLimit: 100_000, Data: word(v)},
				ChainID:  *uint256.MustFromBig(m.ChainConfig.ChainID.ToBig()),
				FeeCap:   *uint256.NewInt(1_000_000_000_000),
			}, *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack.Slice(0, 1)))
	_, debugApi := newCallManyApisForTest(m)

	tracer := "callTracer"
	gas := hexutil.Uint64(100_000)
	read := ethapi.CallArgs{From: &bank, To: &contract, Gas: &gas}
	traceCall := func(block rpc.BlockNumberOrHash, txIndex *int) string {
		config := &tracersConfig.TraceConfig{Tracer: &tracer}
		if txIndex != nil {
			config.TxIndex = new(hexutil.Uint(*txIndex))
		}
		var trace struct{ Output string }
		readGasTrace(t, &trace, func(stream *jsonstream.Stream) error {
			return debugApi.TraceCall(m.Ctx, read, &block, (*DebugTraceCallConfig)(config), stream)
		})
		return trace.Output
	}
	traceCallMany := func(block rpc.BlockNumberOrHash, txIndex *int) string {
		var traces [][]struct{ Output string }
		readGasTrace(t, &traces, func(stream *jsonstream.Stream) error {
			stateCtx := StateContext{BlockNumber: block, TransactionIndex: txIndex}
			return debugApi.TraceCallMany(m.Ctx, []Bundle{{Transactions: []ethapi.CallArgs{read}}}, stateCtx, &tracersConfig.TraceConfig{Tracer: &tracer}, stream)
		})
		require.Len(t, traces, 1)
		require.Len(t, traces[0], 1)
		return traces[0][0].Output
	}
	check := func(t *testing.T, block rpc.BlockNumberOrHash) {
		preState, postState := word(1).String(), word(2).String()
		require.Equal(t, preState, traceCall(block, new(1)), "debug_traceCall txIndex 1")
		require.Equal(t, preState, traceCallMany(block, new(1)), "debug_traceCallMany transactionIndex 1")
		require.Equal(t, postState, traceCall(block, nil), "debug_traceCall without txIndex")
		require.Equal(t, postState, traceCallMany(block, nil), "debug_traceCallMany without transactionIndex")
		require.Equal(t, postState, traceCallMany(block, new(-1)), "debug_traceCallMany transactionIndex -1")
	}

	blockHash := chainPack.Blocks[0].Hash()
	t.Run("head/latest", func(t *testing.T) { check(t, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)) })
	t.Run("head/number", func(t *testing.T) { check(t, rpc.BlockNumberOrHashWithNumber(1)) })
	t.Run("head/hash", func(t *testing.T) { check(t, rpc.BlockNumberOrHashWithHash(blockHash, true)) })

	require.NoError(t, m.InsertChain(chainPack.Slice(1, 2)))
	t.Run("older/number", func(t *testing.T) { check(t, rpc.BlockNumberOrHashWithNumber(1)) })
	t.Run("older/hash", func(t *testing.T) { check(t, rpc.BlockNumberOrHashWithHash(blockHash, true)) })
}

func TestIndexedTraceRejectsPrunedHistoryAtForkchoiceHead(t *testing.T) {
	apis, chainInfo := setupPhysicallyPrunedHistory(t, prunedHistoryConfig{mode: prune.Mode{
		Initialised: true, History: prunedHistoryDistance, Blocks: prune.KeepAllBlocksPruneMode,
	}})
	ctx := t.Context()
	require.NoError(t, apis.rwDB.Update(ctx, func(tx kv.RwTx) error {
		rawdb.WriteForkchoiceHead(tx, chainInfo.old.hash)
		return nil
	}))
	tx, err := apis.debug.db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := rpchelper.GetLatestBlockNumber(tx)
	require.NoError(t, err)
	require.Equal(t, chainInfo.old.num, head)
	require.Less(t, head, chainInfo.head)
	require.NoError(t, rpchelper.CheckBlockExecuted(tx, chainInfo.head))
	_, err = rpchelper.CreateHistoryStateReader(ctx, tx, head, 0, apis.debug._txNumReader)
	require.ErrorIs(t, err, state.ErrPruned)

	for _, selector := range []struct {
		name  string
		block rpc.BlockNumberOrHash
	}{
		{"latest", rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)},
		{"number", rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(head))},
		{"hash", rpc.BlockNumberOrHashWithHash(chainInfo.old.hash, true)},
	} {
		for _, endpoint := range []string{"traceCall", "traceCallMany"} {
			t.Run(selector.name+"/"+endpoint, func(t *testing.T) {
				bundles, simulate := pruneGatingBundle(head)
				simulate.BlockNumber = selector.block
				simulate.TransactionIndex = new(0)
				config := &tracersConfig.TraceConfig{TxIndex: new(hexutil.Uint(0)), Tracer: new("callTracer")}
				var output bytes.Buffer
				stream := jsonstream.New(&output)
				var err error
				if endpoint == "traceCall" {
					err = apis.debug.TraceCall(ctx, bundles[0].Transactions[0], &selector.block, (*DebugTraceCallConfig)(config), stream)
				} else {
					err = apis.debug.TraceCallMany(ctx, bundles, simulate, config, stream)
				}
				require.ErrorIs(t, err, state.ErrPruned)
				require.ErrorContains(t, err, fmt.Sprintf("requested block %d", head))
				require.Empty(t, output.Bytes())
				require.Empty(t, stream.Buffer(), "history must be checked before trace output starts")
			})
		}
	}
}

type recordingCodeStore struct{ lookups atomic.Int64 }

func (s *recordingCodeStore) GetCodeByHash([]byte) ([]byte, bool) {
	s.lookups.Add(1)
	return nil, false
}

type codeSharingCache struct {
	kvcache.Cache
	store *recordingCodeStore
}

func (c codeSharingCache) CodeByHash() state.CodeByHash { return c.store }

func TestTraceBlockLooksUpSharedCodeByHash(t *testing.T) {
	m, chain, _ := rpcdaemontest.CreateTestExecModule(t)
	cache := codeSharingCache{Cache: kvcache.New(kvcache.DefaultCoherentConfig), store: &recordingCodeStore{}}
	baseApi := NewBaseApi(nil, cache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	api := NewPrivateDebugAPI(baseApi, m.DB, nil, &rpccfg.DebugApiConfig{})

	for n := rpc.BlockNumber(1); n <= rpc.BlockNumber(chain.Length()); n++ {
		var buf bytes.Buffer
		s := jsonstream.New(&buf)
		require.NoError(t, api.TraceBlockByNumber(m.Ctx, n, &tracersConfig.TraceConfig{}, s))
		require.NoError(t, s.Flush())
	}
	require.Positive(t, cache.store.lookups.Load(), "a block replay must look committed code up in the shared store")
}

func TestIntermediateRoots(t *testing.T) {
	shanghai := chain.TestChainOsakaConfig.Copy()
	shanghai.CancunTime, shanghai.PragueTime, shanghai.OsakaTime = nil, nil, nil
	runCommitmentV3Tests(t, func(t *testing.T, v3 bool) {
		t.Run("shanghai", func(t *testing.T) { testIntermediateRoots(t, v3, shanghai) })
		t.Run("osaka", func(t *testing.T) { testIntermediateRoots(t, v3, chain.TestChainOsakaConfig) })
		t.Run("amsterdam", func(t *testing.T) { testIntermediateRoots(t, v3, chain.AllProtocolChanges) })
	})
}

// Every root must equal the root rebuilt from the flat state after its transaction. After the
// merge nothing changes state after a block's last transaction unless it has withdrawals, so the
// header root checks the last root and the transaction numbering.
func testIntermediateRoots(t *testing.T, v3 bool, cfg *chain.Config) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	// Stand-ins for the system contracts store their input, so the block's initial system calls
	// change state from Cancun and Prague on: SSTORE(NUMBER, CALLDATALOAD(0)). They are in the
	// genesis, as the tester's own request contracts are written to state but not to the trie.
	system := types.GenesisAccount{Code: common.FromHex("0x5f35435500"), Nonce: 1, Balance: new(big.Int)}
	bankKey, bankAddress := testKey, testAddr
	// The factory deploys its calldata with CREATE2 and salt 0. The contract stores slots 0 and 1
	// on creation; a call stores slot 2, a call with data self-destructs it. Before Cancun that
	// wipes all three, and the factory can then create it again in the same block, with slots 0
	// and 1 only.
	factory := types.CreateAddress(bankAddress, 16)
	factoryCode := common.FromHex("0x600f600c600039600f6000f3" + "366000600037600036600060" + "00f500")
	initCode := common.FromHex("0x60016000556002600155600d6016600039600d6000f336600a576003600255005b33ff")
	contract := types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initCode)))
	// The contract's address already has storage, which its creation clears: no transaction makes such an account, a
	// genesis can.
	gspec := &types.Genesis{Config: cfg.Copy(), Alloc: types.GenesisAlloc{
		bankAddress:                                {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
		contract:                                   {Balance: big.NewInt(1), Storage: map[common.Hash]common.Hash{{5}: {7}}},
		params.BeaconRootsAddress.Value():          system,
		params.HistoryStorageAddress.Value():       system,
		params.WithdrawalRequestAddress.Value():    system,
		params.ConsolidationRequestAddress.Value(): system,
	}}
	var stateGas uint64
	if cfg.AmsterdamTime != nil {
		// From Amsterdam new accounts, code and storage slots also cost state gas.
		stateGas = 2_000_000
		gspec.GasLimit = 60_000_000
		gspec.Alloc[params.BuilderDepositAddress.Value()] = system
		gspec.Alloc[params.BuilderExitAddress.Value()] = system
	}
	m := execmoduletester.New(t, execmoduletester.WithKey(bankKey), execmoduletester.WithoutSystemContracts(),
		execmoduletester.WithGenesisSpec(gspec))
	signer := types.LatestSignerForChainID(nil)
	send := func(block *blockgen.BlockGen, to *common.Address, value uint64, gas uint64, data []byte) {
		nonce := block.TxNonce(bankAddress)
		var txn types.Transaction = types.NewContractCreation(nonce, uint256.NewInt(value), gas+stateGas, uint256.NewInt(1_000_000_000_000), data)
		if to != nil {
			txn = types.NewTransaction(nonce, *to, uint256.NewInt(value), gas+stateGas, uint256.NewInt(1_000_000_000_000), data)
		}
		signed, err := types.SignTx(txn, *signer, bankKey)
		require.NoError(t, err)
		block.AddTx(signed)
	}
	chain, err := m.GenerateChain(8, func(i int, block *blockgen.BlockGen) {
		switch i {
		case 4:
			send(block, nil, 0, 200_000, factoryCode)
		case 5:
			other := common.Address{6}
			send(block, &other, 1, 21000, nil)
			send(block, &factory, 0, 300_000, initCode)
			send(block, &contract, 0, 100_000, nil)
		case 6, 7: // the last block's only root is the one after the self-destruct
			send(block, &contract, 0, 100_000, []byte{1})
			if i == 6 {
				send(block, &factory, 0, 300_000, initCode)
			}
		default:
			for j := range []int{3, 0, 12, 1}[i] {
				to := common.Address{byte(i + 1), byte(j % 4)} // the third block sends to some accounts more than once
				send(block, &to, 1, 21000, nil)
			}
		}
		if i == 2 {
			block.AddWithdrawal(&types.Withdrawal{Address: common.Address{0x77}, Amount: 1})
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	requireCommitmentVariant(t, m, v3)
	ctx := t.Context()
	setCommitmentHistory := func(enabled bool) *DebugAPIImpl {
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return rawdb.WriteDBCommitmentHistoryEnabled(tx, enabled)
		}))
		return newDebugApiForTest(m)
	}

	// The roots are read through the RPC server, with the block hash only.
	serve := func(api *DebugAPIImpl) *rpc.Client {
		server := rpc.NewServer(50, false, false, true, log.New(), 100)
		require.NoError(t, server.RegisterName("debug", PrivateDebugAPI(api)))
		client := rpc.DialInProc(server, log.New())
		t.Cleanup(func() {
			client.Close()
			server.Stop()
		})
		return client
	}

	var emptyBlock common.Hash // refused like any other block
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) (err error) {
		emptyBlock, err = rawdb.ReadCanonicalHash(tx, 2)
		return err
	}))
	var refused rpc.Error
	err = serve(setCommitmentHistory(false)).CallContext(ctx, new([]common.Hash), "debug_intermediateRoots", emptyBlock)
	require.ErrorAs(t, err, &refused)
	require.Equal(t, 4444, refused.ErrorCode())
	require.ErrorContains(t, err, "requires commitment history")

	api := setCommitmentHistory(true)
	client := serve(api)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	genesis, err := m.BlockReader.BlockByNumber(ctx, tx, 0)
	require.NoError(t, err)
	_, err = api.IntermediateRoots(ctx, genesis.Hash(), nil)
	require.EqualError(t, err, "genesis is not traceable")

	var txs, withdrawals int
	for n := uint64(1); ; n++ {
		block, err := m.BlockReader.BlockByNumber(ctx, tx, n)
		require.NoError(t, err)
		if block == nil {
			break
		}
		var roots []common.Hash
		require.NoError(t, client.CallContext(ctx, &roots, "debug_intermediateRoots", block.Hash()))
		require.NotNil(t, roots, "block %d", n) // an empty block has an empty list, not null
		require.Equal(t, stateRootsAfterEachTx(t, api, tx, block), roots, "block %d", n)
		txs += len(roots)
		if len(roots) > 0 && len(block.Withdrawals()) == 0 {
			require.Equal(t, block.Root(), roots[len(roots)-1], "block %d", n)
		} else if len(roots) > 0 {
			// The withdrawals run after the last transaction: the header root has them, and the last root, the
			// state as of the block's last txNum, does not.
			require.NotEqual(t, block.Root(), roots[len(roots)-1], "block %d", n)
			withdrawals++
		}
	}
	require.Equal(t, 23, txs)
	require.Equal(t, 1, withdrawals)

	// The creation in block 6 ran and cleared the storage that the contract's address had in the genesis.
	key := dbutils.GenerateStoragePlainKey(contract, common.Hash{5})
	stored, _, err := tx.GetAsOf(kv.StorageDomain, key, 1)
	require.NoError(t, err)
	require.NotEmpty(t, stored)
	block7, err := api._txNumReader.Min(ctx, tx, 7)
	require.NoError(t, err)
	stored, _, err = tx.GetAsOf(kv.StorageDomain, key, block7)
	require.NoError(t, err)
	require.Empty(t, stored)
}

// stateRootAsOf rebuilds the state root as of txNum from the flat state with the in-memory hex
// trie, which shares no code with the commitment trie.
func stateRootAsOf(t *testing.T, tx kv.TemporalTx, txNum uint64) common.Hash {
	t.Helper()
	storage := map[string]*trie.Trie{}
	slots, err := tx.RangeAsOf(kv.StorageDomain, nil, nil, txNum, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer slots.Close()
	for slots.HasNext() {
		k, v, err := slots.Next()
		require.NoError(t, err)
		if v = bytes.TrimLeft(v, "\x00"); len(v) == 0 {
			continue
		}
		addr := string(k[:length.Addr])
		if storage[addr] == nil {
			storage[addr] = trie.NewInMemoryTrie(nil)
		}
		storage[addr].Update(crypto.Keccak256(k[length.Addr:]), v)
	}
	accountTrie := trie.NewInMemoryTrie(nil)
	accs, err := tx.RangeAsOf(kv.AccountsDomain, nil, nil, txNum, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer accs.Close()
	for accs.HasNext() {
		k, v, err := accs.Next()
		require.NoError(t, err)
		if len(v) == 0 {
			continue
		}
		var acc accounts.Account
		require.NoError(t, accounts.DeserialiseV3(&acc, v))
		acc.Root = empty.RootHash
		if st := storage[string(k)]; st != nil {
			acc.Root = st.Hash()
		}
		accountTrie.UpdateAccount(crypto.Keccak256(k), &acc)
	}
	return accountTrie.Hash()
}

// stateRootsAfterEachTx rebuilds the state root after each transaction of the block: transaction i runs at
// minTxNum+1+i, so the state after it is the state as of the next txNum.
func stateRootsAfterEachTx(t *testing.T, api *DebugAPIImpl, tx kv.TemporalTx, block *types.Block) []common.Hash {
	t.Helper()
	minTxNum, err := api._txNumReader.Min(t.Context(), tx, block.NumberU64())
	require.NoError(t, err)
	roots := make([]common.Hash, len(block.Transactions()))
	for i := range roots {
		roots[i] = stateRootAsOf(t, tx, minTxNum+2+uint64(i))
	}
	return roots
}

// Before EIP-158 a call keeps the empty account it creates, and before Byzantium every receipt has the state root after
// its transaction, which the receipts path computes on its own.
func TestIntermediateRootsPreByzantium(t *testing.T) {
	runCommitmentV3Tests(t, testIntermediateRootsPreByzantium)
}

func testIntermediateRootsPreByzantium(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	// A call stores 3 in slot 2, a call with data self-destructs the contract. Slots 0 and 1 are in the genesis.
	contract := common.Address{0xcc}
	gspec := &types.Genesis{Config: delayedSpuriousDragonConfig(), Alloc: types.GenesisAlloc{
		testAddr: {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
		contract: {Code: common.FromHex("0x36600a576003600255005b33ff"), Storage: map[common.Hash]common.Hash{{}: {31: 1}, {31: 1}: {31: 2}}},
	}}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithoutSystemContracts(),
		execmoduletester.WithGenesisSpec(gspec))
	send := func(block *blockgen.BlockGen, to common.Address, value uint64, data []byte) {
		txn := types.NewTransaction(block.TxNonce(testAddr), to, uint256.NewInt(value), 100_000, uint256.NewInt(1_000_000_000), data)
		signed, err := types.SignTx(txn, *types.LatestSignerForChainID(nil), testKey)
		require.NoError(t, err)
		block.AddTx(signed)
	}
	emptyAccount := common.Address{0xe1}
	chain, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		switch i {
		case 0:
			send(block, contract, 0, nil) // slot 2, a block before the self-destruct
			send(block, emptyAccount, 0, nil)
		case 1:
			send(block, contract, 0, []byte{1})
			send(block, contract, 1, nil) // funds the destroyed address again
			send(block, common.Address{0xe2}, 0, nil)
		case 2: // Spurious Dragon: the touched empty account goes, and a call to a missing one creates none
			send(block, emptyAccount, 0, nil)
			send(block, common.Address{0xe3}, 0, nil)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	requireCommitmentVariant(t, m, v3)
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := newDebugApiForTest(m)
	tx, err := m.DB.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for _, block := range chain.Blocks {
		roots, err := api.IntermediateRoots(t.Context(), block.Hash(), nil)
		require.NoError(t, err)
		require.Equal(t, stateRootsAfterEachTx(t, api, tx, block), roots, "block %d", block.NumberU64())
		receipts, err := api.getReceipts(t.Context(), tx, block)
		require.NoError(t, err)
		for i, receipt := range receipts {
			require.Equal(t, roots[i][:], receipt.PostState, "block %d tx %d", block.NumberU64(), i)
		}
	}
}

// TestIntermediateRootsTimeout pins that the EVM timeout ends a replay or a fold with the abort error. The first
// block's only transaction runs about 80 ms of pairing checks, far past the 1 ms timeout and a timer tick on Windows,
// whose clock moves only on the tick, so the result does not depend on the clock's resolution. The second block's only
// transaction creates a contract over 50,000 stored slots, which its fold reads and clears for about 100 ms, far past
// the tick and the replay.
func TestIntermediateRootsTimeout(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	slots := map[common.Hash]common.Hash{}
	for i := range 50_000 {
		slots[common.BigToHash(big.NewInt(int64(i)))] = common.Hash{31: 1}
	}
	gspec := &types.Genesis{Config: chain.TestChainOsakaConfig.Copy(), GasLimit: 30_000_000, Alloc: types.GenesisAlloc{
		testAddr:                         {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
		types.CreateAddress(testAddr, 1): {Balance: big.NewInt(1), Storage: slots},
	}}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(gspec))
	// The generators of G1 and G2 (EIP-197 encoding); every pair is checked and multiplied into the product.
	pair := common.FromHex("0x" + strings.Repeat("0", 63) + "1" + strings.Repeat("0", 63) + "2" +
		"198e9393920d483a7260bfb731fb5d25f1aa493335a9e71297e485b7aef312c2" +
		"1800deef121f1e76426a00665e5c4479674322d4f75edadd46debd5cd992f6ed" +
		"090689d0585ff075ec9e99ad690c3395bc4b313370b38ef355acdadcd122975b" +
		"12c85ea5db8c6deb4aab71808dcb408fe3d1e7690c43d37b4ce6cc0166fa7daa")
	pairing := common.BytesToAddress([]byte{8})
	txns := []types.Transaction{
		types.NewTransaction(0, pairing, uint256.NewInt(0), 16_000_000, uint256.NewInt(1_000_000_000_000), bytes.Repeat(pair, 400)),
		types.NewContractCreation(1, uint256.NewInt(0), 100_000, uint256.NewInt(1_000_000_000_000), nil),
	}
	chain, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		txn, err := types.SignTx(txns[i], *types.LatestSignerForChainID(nil), testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := newDebugApiForTest(m)
	api.evmCallTimeout = time.Millisecond
	for _, block := range chain.Blocks {
		_, err = api.IntermediateRoots(t.Context(), block.Hash(), nil)
		require.EqualError(t, err, "execution aborted (timeout = 1ms)", "block %d", block.NumberU64())
	}
}

// intermediateRootsTransferChain returns a chain of two blocks with two transfers each, with commitment history.
func intermediateRootsTransferChain(t *testing.T, config *chain.Config) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	gspec := &types.Genesis{Config: config, Alloc: types.GenesisAlloc{
		testAddr: {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
	}}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(gspec))
	chain, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		for j := range 2 {
			txn := types.NewTransaction(block.TxNonce(testAddr), common.Address{0xe0, byte(i), byte(j)}, uint256.NewInt(1), 21_000, uint256.NewInt(1_000_000_000_000), nil)
			signed, err := types.SignTx(txn, *types.LatestSignerForChainID(nil), testKey)
			require.NoError(t, err)
			block.AddTx(signed)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	return m, chain
}

func TestIntermediateRootsRejectsTxNumBoundsNotMatchingBody(t *testing.T) {
	m, chain := intermediateRootsTransferChain(t, chain.TestChainOsakaConfig.Copy())
	block := chain.Blocks[1]
	// Moving the parent's last txNum by one moves this block's first txNum, so the bounds hold one transaction less.
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		parentMax, err := m.BlockReader.TxnumReader().Max(t.Context(), tx, block.NumberU64()-1)
		if err != nil {
			return err
		}
		return tx.Put(kv.MaxTxNum, hexutil.EncodeTs(block.NumberU64()-1), hexutil.EncodeTs(parentMax+1))
	}))
	_, err := newDebugApiForTest(m).IntermediateRoots(t.Context(), block.Hash(), nil)
	require.ErrorContains(t, err, "txNum bounds")
}

// TestIntermediateRootsReturnsCallerCancellation cancels the caller while the only transaction runs about 80 ms of
// pairing checks, far below the EVM timeout.
func TestIntermediateRootsReturnsCallerCancellation(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	gspec := &types.Genesis{Config: chain.TestChainOsakaConfig.Copy(), GasLimit: 30_000_000, Alloc: types.GenesisAlloc{
		testAddr: {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
	}}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(gspec))
	pair := common.FromHex("0x" + strings.Repeat("0", 63) + "1" + strings.Repeat("0", 63) + "2" +
		"198e9393920d483a7260bfb731fb5d25f1aa493335a9e71297e485b7aef312c2" +
		"1800deef121f1e76426a00665e5c4479674322d4f75edadd46debd5cd992f6ed" +
		"090689d0585ff075ec9e99ad690c3395bc4b313370b38ef355acdadcd122975b" +
		"12c85ea5db8c6deb4aab71808dcb408fe3d1e7690c43d37b4ce6cc0166fa7daa")
	chain, err := m.GenerateChain(1, func(_ int, block *blockgen.BlockGen) {
		txn := types.NewTransaction(0, common.BytesToAddress([]byte{8}), uint256.NewInt(0), 16_000_000, uint256.NewInt(1_000_000_000_000), bytes.Repeat(pair, 400))
		signed, err := types.SignTx(txn, *types.LatestSignerForChainID(nil), testKey)
		require.NoError(t, err)
		block.AddTx(signed)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	api := newDebugApiForTest(m)
	api.evmCallTimeout = time.Hour
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(10*time.Millisecond, cancel)
	_, err = api.IntermediateRoots(ctx, chain.TopBlock.Hash(), nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestIntermediateRootsPrunedCommitmentHistory(t *testing.T) {
	runCommitmentV3Tests(t, testIntermediateRootsPrunedCommitmentHistory)
}

func testIntermediateRootsPrunedCommitmentHistory(t *testing.T, v3 bool) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	m, _, _, _ := chainWithDeployedContract(t)
	requireCommitmentVariant(t, m, v3)
	pruneCommitmentHistoryBelow(t, m, 3)
	api := newDebugApiForTest(m)
	ctx := t.Context()

	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	commitmentStart, err := tx.Debug().HistoryStartFrom(kv.CommitmentDomain)
	require.NoError(t, err)
	for n := uint64(1); ; n++ {
		block, err := m.BlockReader.BlockByNumber(ctx, tx, n)
		require.NoError(t, err)
		if block == nil {
			break
		}
		minTxNum, err := m.BlockReader.TxnumReader().Min(ctx, tx, n)
		require.NoError(t, err)
		roots, err := api.IntermediateRoots(ctx, block.Hash(), nil)
		if minTxNum < commitmentStart {
			requirePrunedProofError(t, err)
			continue
		}
		require.NoError(t, err, "block %d", n)
		require.Len(t, roots, len(block.Transactions()))
	}
}

func TestIntermediateRootsCommitmentNotAtParentBlock(t *testing.T) {
	runCommitmentV3Tests(t, testIntermediateRootsCommitmentNotAtParentBlock)
}

func testIntermediateRootsCommitmentNotAtParentBlock(t *testing.T, v3 bool) {
	m, _ := chainWithoutStoredCommitmentHistory(t, v3)
	ctx := t.Context()
	var block1 common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) (err error) {
		block1, err = rawdb.ReadCanonicalHash(tx, 1)
		return err
	}))
	_, err := newDebugApiForTest(m).IntermediateRoots(ctx, block1, nil)
	requirePrunedProofError(t, err)
	require.ErrorContains(t, err, "commitment trie for block")
}

// The roots are rebuilt from the keys history recorded for the block, so a block below the
// state history window must be refused rather than answered with the block-start root.
func TestIntermediateRootsPrunedStateHistory(t *testing.T) {
	for _, tc := range []struct{ config, want string }{
		{"blocks", "history is available"},
		{"archive_blocks_window", "blocks are available"},
	} {
		t.Run(tc.config, func(t *testing.T) {
			i := slices.IndexFunc(pruneGatingConfigs, func(c pruneGatingConfig) bool { return c.name == tc.config })
			apis, chainInfo := setupPruneGating(t, pruneGatingConfigs[i])
			require.NoError(t, apis.rwDB.Update(t.Context(), func(tx kv.RwTx) error {
				return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
			}))
			_, err := apis.debug.IntermediateRoots(t.Context(), chainInfo.old.hash, nil)
			requirePrunedProofError(t, err)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestIntermediateRootsMissingBody(t *testing.T) {
	apis, chainInfo := setupPruneGating(t, pruneGatingConfigs[0])
	require.NoError(t, apis.rwDB.Update(t.Context(), func(tx kv.RwTx) error {
		rawdb.DeleteBody(tx, chainInfo.recent.hash, chainInfo.recent.num)
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	_, err := apis.debug.IntermediateRoots(t.Context(), chainInfo.recent.hash, nil)
	require.EqualError(t, err, fmt.Sprintf("block %d not found", chainInfo.recent.num))
}

// opcodeCount is what one instance of the opcodeCounter test tracer saw: every opcode, and the opcodes seen up to its
// first Stop, which AssembleTracer calls at the trace timeout, or when the transaction ends.
type opcodeCount struct {
	ops, opsAtStop atomic.Int64
	stopReason     atomic.Pointer[error]
}

var (
	registerOpcodeCounter sync.Once
	opcodeCountsMu        sync.Mutex
	opcodeCounts          []*opcodeCount
)

type (
	opcodeHookKey struct{}
	resultHookKey struct{}
)

func onHundredthOpcode(ctx context.Context, run func()) context.Context {
	return context.WithValue(ctx, opcodeHookKey{}, run)
}

// withTraceResult makes the opcodeCounter tracer write its result with write.
func withTraceResult(ctx context.Context, write func(txnIndex int, s *jsonstream.Stream)) context.Context {
	return context.WithValue(ctx, resultHookKey{}, write)
}

// useOpcodeCounter registers the opcodeCounter tracer and forgets the counts of earlier traces.
func useOpcodeCounter() {
	registerOpcodeCounter.Do(func() {
		tracers.RegisterLookup(false, func(name string, ctx *tracers.Context, _ json.RawMessage) (*tracers.Tracer, error) {
			if name != "opcodeCounter" {
				return nil, errors.New("not opcodeCounter")
			}
			c := new(opcodeCount)
			c.opsAtStop.Store(-1)
			opcodeCountsMu.Lock()
			opcodeCounts = append(opcodeCounts, c)
			opcodeCountsMu.Unlock()
			onOpcode, _ := ctx.Ctx.Value(opcodeHookKey{}).(func())
			writeResult, _ := ctx.Ctx.Value(resultHookKey{}).(func(int, *jsonstream.Stream))
			tracer := &tracers.Tracer{
				Hooks: &tracing.Hooks{OnOpcodeV2: func(uint64, byte, mdgas.MdGas, mdgas.MdGasCost, tracing.OpContext, []byte, int, error) {
					if c.ops.Add(1) == 100 && onOpcode != nil {
						onOpcode()
					}
				}},
				GetResult: func() (json.RawMessage, error) {
					if reason := c.stopReason.Load(); reason != nil {
						return nil, *reason // as the built-in tracers answer once stopped
					}
					return json.RawMessage(`{}`), nil
				},
				Stop: func(err error) {
					if c.opsAtStop.CompareAndSwap(-1, c.ops.Load()) {
						c.stopReason.Store(&err)
					}
				},
			}
			if writeResult != nil {
				tracer.MarshalFastJSONTo = func(s *jsonstream.Stream) error {
					if reason := c.stopReason.Load(); reason != nil {
						return *reason
					}
					writeResult(ctx.TxIndex, s)
					return nil
				}
			}
			return tracer, nil
		})
	})
	opcodeCountsMu.Lock()
	opcodeCounts = nil
	opcodeCountsMu.Unlock()
}

// traceTimeoutLoop hashes 64 KiB per iteration until its gas runs out.
var traceTimeoutLoop = program.New().Op(vm.JUMPDEST).Push(0xffff).Push(0).Op(vm.KECCAK256).Op(vm.POP).Push(0).Op(vm.JUMP).Bytes()

// traceTimeoutChain has one block with two contract creations whose init code is traceTimeoutLoop, each with the
// transaction gas cap.
func traceTimeoutChain(t *testing.T) (*execmoduletester.ExecModuleTester, *types.Block, common.Address) {
	t.Helper()
	m, key, bank := systemContractsGenesis(t, chain.AllProtocolChanges.Copy())
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	pack, err := m.GenerateChain(1, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		for nonce := range 2 {
			txn, err := types.SignTx(types.NewContractCreation(uint64(nonce), uint256.NewInt(0), params.MaxTxnGasLimit, uint256.NewInt(10_000_000_000), traceTimeoutLoop), *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	return m, pack.TopBlock, bank
}

type slowTraceWriter struct{ delay time.Duration }

func (w slowTraceWriter) Write(p []byte) (int, error) {
	time.Sleep(w.delay)
	return len(p), nil
}

// A trace timeout must stop the running transaction. Sequential replay must stop there too,
// because the transaction that timed out leaves partial state.
func TestTraceTimeoutStopsTheTransaction(t *testing.T) {
	m, block, bank := traceTimeoutChain(t)
	useOpcodeCounter()
	counter := "opcodeCounter"
	full := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 5 * time.Minute}), m.DB, nil, &rpccfg.DebugApiConfig{})
	require.NoError(t, full.TraceTransaction(m.Ctx, block.Transactions()[0].Hash(), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard)))
	require.Len(t, opcodeCounts, 1)
	fullOps := opcodeCounts[0].ops.Load()
	require.Greater(t, fullOps, int64(1000), "the control trace must run well past the 100th opcode")

	const timeout = 20 * time.Millisecond
	// Fake time advances while the trace is blocked. Sleeping past the deadline lets
	// the cancellation callbacks finish before the EVM resumes.
	const tracePause = 2 * timeout
	api := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: timeout}), m.DB, nil, &rpccfg.DebugApiConfig{})
	gas := hexutil.Uint64(params.MaxTxnGasLimit)
	data := hexutil.Bytes(traceTimeoutLoop)
	call := ethapi.CallArgs{From: &bank, Gas: &gas, Data: &data}
	at := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(block.NumberU64()))
	for _, tc := range []struct {
		name  string
		cpus  int // block methods: 1 traces the transactions in turn, 16 in parallel
		trace func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error
	}{
		{name: "debug_traceTransaction", trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceTransaction(ctx, block.Transactions()[0].Hash(), config, stream)
		}},
		{name: "debug_traceCall", trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceCall(ctx, call, &at, (*DebugTraceCallConfig)(config), stream)
		}},
		{name: "debug_traceCallMany", trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceCallMany(ctx, []Bundle{{Transactions: []ethapi.CallArgs{call, call}}}, StateContext{BlockNumber: at}, config, stream)
		}},
		{name: "debug_traceBlockByNumber", cpus: 1, trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceBlockByNumber(ctx, rpc.BlockNumber(block.NumberU64()), config, stream)
		}},
		{name: "debug_traceBlockByHash", cpus: 1, trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceBlockByHash(ctx, block.Hash(), config, stream)
		}},
		{name: "debug_traceBlockByNumber parallel", cpus: 16, trace: func(ctx context.Context, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
			return api.TraceBlockByNumber(ctx, rpc.BlockNumber(block.NumberU64()), config, stream)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.cpus > 0 {
				withReplayCPUs(t, tc.cpus)
			}
			t.Run("opcodeCounter", func(t *testing.T) {
				useOpcodeCounter()
				var err error
				synctest.Test(t, func(t *testing.T) {
					ctx := onHundredthOpcode(t.Context(), func() { time.Sleep(tracePause) })
					err = tc.trace(ctx, &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard))
				})
				// Stop runs on a separate goroutine. synctest waits for it before returning.
				for _, c := range opcodeCounts {
					require.NotEqual(t, int64(-1), c.opsAtStop.Load(), "the tracer must receive Stop")
					require.Less(t, c.ops.Load()-c.opsAtStop.Load(), fullOps/10, "opcodes run after the timeout")
				}
				if tc.cpus != 16 {
					require.Len(t, opcodeCounts, 1, "no transaction is traced after the one that timed out")
					require.Equal(t, int64(100), opcodeCounts[0].opsAtStop.Load(), "the deadline must fire during the first transaction")
				}
				require.EqualError(t, err, "execution timeout")
			})
			t.Run("structLogger", func(t *testing.T) {
				// The memory makes the trace too large for the free chunks, so the slow writer holds back the parallel path too.
				config := &tracersConfig.TraceConfig{LogConfig: &logger.LogConfig{EnableMemory: true}}
				synctest.Test(t, func(t *testing.T) {
					withWaitingTraceSlots(t, 1)
					stream := jsonstream.New(slowTraceWriter{delay: tracePause})
					require.EqualError(t, tc.trace(t.Context(), config, stream), "execution timeout")
				})
			})
		})
	}
}

// TestTraceCancelStopsTheTransaction cancels the request while the traced loop runs: the request fails with the
// cancellation, not as a timeout, and the loop stops soon after it.
func TestTraceCancelStopsTheTransaction(t *testing.T) {
	m, block, _ := traceTimeoutChain(t)
	useOpcodeCounter()
	counter := "opcodeCounter"
	api := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 5 * time.Minute}), m.DB, nil, &rpccfg.DebugApiConfig{})
	require.NoError(t, api.TraceTransaction(m.Ctx, block.Transactions()[0].Hash(), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard)))
	require.Len(t, opcodeCounts, 1)
	fullOps := opcodeCounts[0].ops.Load()

	useOpcodeCounter()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx = onHundredthOpcode(ctx, func() {
			cancel()
			// A separate goroutine stops the EVM. Let it finish before the next opcode.
			synctest.Wait()
		})
		err := api.TraceTransaction(ctx, block.Transactions()[0].Hash(), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard))
		require.ErrorIs(t, err, context.Canceled)
	})
	require.Len(t, opcodeCounts, 1)
	require.Less(t, opcodeCounts[0].ops.Load(), fullOps/2, "opcodes run after the cancel")
}

// TestTraceBlockCancelInLastTransaction cancels a block trace while its last transaction runs: the request fails
// with the cancellation and does not answer the cut block as complete.
func TestTraceBlockCancelInLastTransaction(t *testing.T) {
	withReplayCPUs(t, 2) // two Ps, but too few to take the parallel path
	m, block, _ := traceTimeoutChain(t)
	useOpcodeCounter()
	counter := "opcodeCounter"
	ctx, cancel := context.WithCancel(m.Ctx)
	defer cancel()
	var started atomic.Int32
	ctx = onHundredthOpcode(ctx, func() {
		if int(started.Add(1)) == len(block.Transactions()) {
			cancel()
		}
	})
	api := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 5 * time.Minute}), m.DB, nil, &rpccfg.DebugApiConfig{})
	err := api.TraceBlockByHash(ctx, block.Hash(), &tracersConfig.TraceConfig{Tracer: &counter}, jsonstream.New(io.Discard))
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, opcodeCounts, len(block.Transactions()))
}
