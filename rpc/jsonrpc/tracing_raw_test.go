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

package jsonrpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// rawTraceTestChain builds three blocks with the beacon roots and block history contracts: block 1 deploys a probe
// that stores what those contracts return for its own block, blocks 2 and 3 call it twice and send a transfer.
// The sibling chain differs in block 3 only: another extra (so another beacon root) and transfer amount.
func rawTraceTestChain(t testing.TB, sibling bool) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
	t.Helper()
	m, key, bank := systemContractsGenesis(t, chain.AllProtocolChanges.Copy())
	probe := program.New().
		Op(vm.TIMESTAMP).Push(0).Op(vm.MSTORE).
		StaticCall(nil, params.BeaconRootsAddress.Value(), 0, 32, 0, 32).Op(vm.POP).
		Push(0).Op(vm.MLOAD).Push(0).Op(vm.SSTORE).
		Push(1).Op(vm.NUMBER).Op(vm.SUB).Push(0).Op(vm.MSTORE).
		StaticCall(nil, params.HistoryStorageAddress.Value(), 0, 32, 0, 32).Op(vm.POP).
		Push(0).Op(vm.MLOAD).Push(1).Op(vm.SSTORE).Bytes()
	probeAddr := types.CreateAddress(bank, 0)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gasPrice := uint256.NewInt(10_000_000_000)
	var nonce uint64
	sign := func(txn types.Transaction) types.Transaction {
		signed, err := types.SignTx(txn, *signer, key)
		require.NoError(t, err)
		nonce++
		return signed
	}
	pack, err := m.GenerateChain(3, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		if i == 0 {
			b.AddTx(sign(types.NewContractCreation(nonce, uint256.NewInt(0), 500_000, gasPrice, program.New().ReturnViaCodeCopy(probe).Bytes())))
			return
		}
		amount := uint64(5)
		if sibling && i == 2 {
			b.SetExtra([]byte("sibling"))
			amount = 7
		}
		b.AddTx(sign(types.NewTransaction(nonce, probeAddr, uint256.NewInt(0), 2_000_000, gasPrice, nil)))
		b.AddTx(sign(types.NewTransaction(nonce, common.Address{0x30}, uint256.NewInt(amount), 500_000, gasPrice, nil)))
		b.AddTx(sign(types.NewTransaction(nonce, probeAddr, uint256.NewInt(0), 2_000_000, gasPrice, nil)))
	})
	require.NoError(t, err)
	return m, pack
}

func rawTraceConfigs() map[string]func() *tracersConfig.TraceConfig {
	named := func(name string, cfg string) func() *tracersConfig.TraceConfig {
		return func() *tracersConfig.TraceConfig {
			c := &tracersConfig.TraceConfig{Tracer: &name}
			if cfg != "" {
				raw := json.RawMessage(cfg)
				c.TracerConfig = &raw
			}
			return c
		}
	}
	return map[string]func() *tracersConfig.TraceConfig{
		"nil config":              func() *tracersConfig.TraceConfig { return nil },
		"struct logger":           func() *tracersConfig.TraceConfig { return &tracersConfig.TraceConfig{} },
		"callTracer withLog":      withLogCallTracer,
		"prestateTracer":          named("prestateTracer", ""),
		"prestateTracer diffMode": prestateDiffTracer,
		"flatCallTracer":          named("flatCallTracer", ""),
		"4byteTracer":             named("4byteTracer", ""),
	}
}

func rawBlock(t testing.TB, block *types.Block) hexutil.Bytes {
	t.Helper()
	raw, err := rlp.EncodeToBytes(block)
	require.NoError(t, err)
	return raw
}

func traceOutput(t *testing.T, trace func(*jsonstream.Stream) error) string {
	t.Helper()
	out, err := streamedResult(trace)
	require.NoError(t, err)
	return string(out.([]byte))
}

// TestTraceBlockMatchesTraceBlockByHash pins that a stored block traced from its RLP gives the bytes of
// debug_traceBlockByHash, with the block's system calls run instead of read from history.
func TestTraceBlockMatchesTraceBlockByHash(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	withReplayCPUs(t, 16)
	for name, config := range rawTraceConfigs() {
		t.Run(name, func(t *testing.T) {
			for _, block := range pack.Blocks {
				byHash := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlockByHash(m.Ctx, block.Hash(), config(), s) })
				raw := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), config(), s) })
				require.Equal(t, byHash, raw, "block %d", block.NumberU64())
			}
		})
	}
}

// TestTraceBlockNotStored traces the next block on the head, and a sibling of a stored block, against the
// by-hash trace of the same block on a node that imported it. The sibling has another beacon root and its
// second probe call reads the first one's writes, so neither the stored block's history nor parallel replay
// can give its answer.
func TestTraceBlockNotStored(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	sm, siblingPack := rawTraceTestChain(t, true)
	require.NoError(t, sm.InsertChain(siblingPack))
	siblingAPI := newDebugApiForTest(sm)
	sibling := siblingPack.TopBlock
	require.NotEqual(t, pack.TopBlock.Hash(), sibling.Hash())
	withReplayCPUs(t, 16)

	t.Run("next block on the head", func(t *testing.T) {
		require.NoError(t, m.InsertChain(pack.Slice(0, 2)))
		api := newDebugApiForTest(m)
		for name, config := range rawTraceConfigs() {
			want := traceOutput(t, func(s *jsonstream.Stream) error {
				return siblingAPI.TraceBlockByHash(sm.Ctx, sibling.Hash(), config(), s)
			})
			got := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, sibling), config(), s) })
			require.Equal(t, want, got, name)
		}
	})
	t.Run("sibling of a stored block", func(t *testing.T) {
		require.NoError(t, m.InsertChain(pack))
		api := newDebugApiForTest(m)
		for name, config := range rawTraceConfigs() {
			want := traceOutput(t, func(s *jsonstream.Stream) error {
				return siblingAPI.TraceBlockByHash(sm.Ctx, sibling.Hash(), config(), s)
			})
			got := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, sibling), config(), s) })
			require.Equal(t, want, got, name)
			stored := traceOutput(t, func(s *jsonstream.Stream) error {
				return api.TraceBlockByHash(m.Ctx, pack.TopBlock.Hash(), config(), s)
			})
			require.NotEqual(t, stored, got, name)
		}
	})
}

// TestTraceBlockErrors pins the answer to input that cannot be traced; nothing is written to the stream.
func TestTraceBlockErrors(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	top := pack.TopBlock
	raw := rawBlock(t, top)
	withHeader := func(change func(*types.Header)) hexutil.Bytes {
		header := types.CopyHeader(top.HeaderNoCopy())
		change(header)
		return rawBlock(t, top.WithSeal(header))
	}
	parentGas := pack.Blocks[1].GasLimit()
	bigGas := types.NewTransaction(0, common.Address{0x30}, uint256.NewInt(0), top.GasLimit()+1, uint256.NewInt(0), nil)

	for _, tc := range []struct {
		name string
		blob hexutil.Bytes
		code int
		want string
	}{
		{"empty", hexutil.Bytes{}, -32000, "could not decode block: EOF"},
		{"truncated", raw[:len(raw)-1], -32000, "could not decode block: rlp: value size exceeds available input length"},
		{"trailing byte", append(append(hexutil.Bytes{}, raw...), 0x80), -32000, "could not decode block: rlp: input contains more than one value"},
		{"genesis", rawBlock(t, m.Genesis), -32000, "genesis is not traceable"},
		{"unknown parent", withHeader(func(h *types.Header) { h.ParentHash = common.Hash{0xaa} }), -32000, "block not found: 0xaa00000000000000000000000000000000000000000000000000000000000000"},
		{"number below parent+1", withHeader(func(h *types.Header) { h.Number.SetUint64(2) }), -32602, "block number 2 does not follow parent block 2"},
		{"number above parent+1", withHeader(func(h *types.Header) { h.Number.SetUint64(4) }), -32602, "block number 4 does not follow parent block 2"},
		// 2^64 + 3: its low 64 bits are parent+1.
		{"number above 2^64", withHeader(func(h *types.Header) { h.Number.Add(new(uint256.Int).Lsh(uint256.NewInt(1), 64), uint256.NewInt(3)) }), -32602, "block number 18446744073709551619 does not follow parent block 2"},
		{"gas limit off the parent's", withHeader(func(h *types.Header) { h.GasLimit = 2 * parentGas }), -32602, fmt.Sprintf("invalid gas limit: have %d, want %d +-= %d", 2*parentGas, parentGas, parentGas/1024-1)},
		// The gas check comes before sender recovery, so the transaction needs no signature.
		{"transaction gas above the block's", rawBlock(t, types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: []types.Transaction{bigGas}, Withdrawals: top.Withdrawals()}, nil)), -32602, fmt.Sprintf("transaction %x gas %d above block gas limit %d", bigGas.Hash(), top.GasLimit()+1, top.GasLimit())},
		{"blob gas price overflow", withHeader(func(h *types.Header) { h.ExcessBlobGas = new(uint64(math.MaxUint64)) }), -32602, "blob gas price overflow: excessBlobGas 18446744073709551615"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			err := api.TraceBlock(m.Ctx, tc.blob, nil, stream)
			require.EqualError(t, err, tc.want)
			require.Equal(t, tc.code, rpcErrorCode(err))
			require.NoError(t, stream.Flush())
			require.Empty(t, buf.Bytes())
		})
	}

	t.Run("transaction gas at the block's", func(t *testing.T) {
		atLimit := types.NewTransaction(0, common.Address{0x30}, uint256.NewInt(0), top.GasLimit(), uint256.NewInt(0), nil)
		block := types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: []types.Transaction{atLimit}, Withdrawals: top.Withdrawals()}, nil)
		traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), nil, s) })
	})

	t.Run("parent not canonical", func(t *testing.T) {
		_, siblingPack := rawTraceTestChain(t, true)
		require.NoError(t, m.InsertChain(siblingPack))
		child := withHeader(func(h *types.Header) { h.ParentHash = top.Hash(); h.Number.SetUint64(4) })
		err := api.TraceBlock(m.Ctx, child, nil, jsonstream.New(&bytes.Buffer{}))
		require.EqualError(t, err, fmt.Sprintf("hash %x is not currently canonical", top.Hash()))
		require.Equal(t, -32603, rpcErrorCode(err))
	})
}

// rpcErrorCode is the JSON-RPC code a client gets for err.
func rpcErrorCode(err error) int {
	if e, ok := errors.AsType[rpc.Error](err); ok {
		return e.ErrorCode()
	}
	return -32000
}

// TestTraceBlockTransactionError pins that a transaction that cannot run is answered in its own entry and the
// block's other transactions are still traced, as debug_traceBlockByHash does.
func TestTraceBlockTransactionError(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	top := pack.TopBlock
	txns := top.Transactions()
	// The first transaction of block 2 again: its nonce is used.
	body := &types.Body{Transactions: []types.Transaction{txns[0], pack.Blocks[1].Transactions()[0], txns[1]}, Withdrawals: top.Withdrawals()}
	block := types.NewBlockFromNetwork(top.HeaderNoCopy(), body, nil)
	var results []struct {
		TxHash common.Hash     `json:"txHash"`
		Result json.RawMessage `json:"result"`
		Error  json.RawMessage `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(traceOutput(t, func(s *jsonstream.Stream) error {
		return api.TraceBlock(m.Ctx, rawBlock(t, block), withLogCallTracer(), s)
	})), &results))
	require.Len(t, results, 3)
	require.NotEmpty(t, results[0].Result)
	require.Contains(t, string(results[1].Error), "nonce too low")
	require.NotEmpty(t, results[2].Result)
}

// TestTraceBlockIgnoresHeaderGasUsed pins that a supplied header's gas used is not checked by the trace
// assertion, which panics on a stored block whose replay disagrees with it.
func TestTraceBlockIgnoresHeaderGasUsed(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = true
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	header := types.CopyHeader(pack.TopBlock.HeaderNoCopy())
	header.GasUsed++
	traceOutput(t, func(s *jsonstream.Stream) error {
		return api.TraceBlock(m.Ctx, rawBlock(t, pack.TopBlock.WithSeal(header)), nil, s)
	})
}

// TestTraceBlockDeadline pins that the whole request ends at the server's EVM timeout: the transactions of a
// supplied block together are not bounded by its gas limit. 200 free endless loops at the transaction gas cap take
// far longer than the timeout.
func TestTraceBlockDeadline(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 50 * time.Millisecond}), m.DB, nil, &rpccfg.DebugApiConfig{})
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	loop := program.New().Op(vm.JUMPDEST).Push(0).Op(vm.JUMP).Bytes()
	txns := make([]types.Transaction, 200)
	for i := range txns {
		txns[i], err = types.SignTx(types.NewContractCreation(uint64(i), uint256.NewInt(0), params.MaxTxnGasLimit, uint256.NewInt(0), loop), *signer, key)
		require.NoError(t, err)
	}
	top := pack.TopBlock
	block := types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: txns, Withdrawals: top.Withdrawals()}, nil)
	err = api.TraceBlock(m.Ctx, rawBlock(t, block), withLogCallTracer(), jsonstream.New(&bytes.Buffer{}))
	require.EqualError(t, err, "execution aborted (timeout = 50ms)")
}

// TestTraceBlockOverridesAfterSystemCalls pins that state overrides apply after the block's system calls, as on
// the by-hash path, where history already holds the system calls' writes.
func TestTraceBlockOverridesAfterSystemCalls(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	top := pack.TopBlock
	// EIP-4788 keeps the beacon root of a timestamp in slot timestamp % 8191 + 8191.
	slot := common.BigToHash(uint256.NewInt(top.Time()%8191 + 8191).ToBig())
	config := func() *tracersConfig.TraceConfig {
		c := prestateDiffTracer()
		c.StateOverrides = &ethapi.StateOverrides{params.BeaconRootsAddress: {StateDiff: &map[common.Hash]common.Hash{slot: {0x42}}}}
		return c
	}
	byHash := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlockByHash(m.Ctx, top.Hash(), config(), s) })
	raw := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, top), config(), s) })
	require.Equal(t, byHash, raw)
	require.Contains(t, raw, "0x4200000000000000000000000000000000000000000000000000000000000000")
}

// FuzzTraceBlock feeds arbitrary bytes and changed blocks to debug_traceBlock: it must not panic, a failed
// request writes nothing, and an answer is valid JSON.
func FuzzTraceBlock(f *testing.F) {
	m, pack := rawTraceTestChain(f, false)
	require.NoError(f, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	configs := rawTraceConfigs()
	names := make([]string, 0, len(configs))
	for name := range configs {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, block := range pack.Blocks {
		raw := rawBlock(f, block)
		f.Add([]byte(raw), uint8(0))
		f.Add([]byte(raw[:len(raw)/2]), uint8(1))
		header := types.CopyHeader(block.HeaderNoCopy())
		header.ExcessBlobGas = new(uint64(math.MaxUint64))
		f.Add([]byte(rawBlock(f, block.WithSeal(header))), uint8(2))
	}
	f.Fuzz(func(t *testing.T, blob []byte, tracer uint8) {
		var buf bytes.Buffer
		stream := jsonstream.New(&buf)
		err := api.TraceBlock(m.Ctx, blob, configs[names[int(tracer)%len(names)]](), stream)
		require.NoError(t, stream.Flush())
		if err != nil {
			require.Empty(t, buf.Bytes(), err.Error())
			return
		}
		require.True(t, json.Valid(buf.Bytes()), buf.String())
	})
}
