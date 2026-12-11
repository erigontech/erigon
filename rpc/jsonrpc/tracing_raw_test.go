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
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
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
// The sibling chain differs in block 3 only: another extra and transfer amount.
func rawTraceTestChain(t *testing.T, sibling bool) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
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
		"nil config":         func() *tracersConfig.TraceConfig { return nil },
		"struct logger":      func() *tracersConfig.TraceConfig { return &tracersConfig.TraceConfig{} },
		"callTracer withLog": withLogCallTracer,
		"callTracer no refunds": func() *tracersConfig.TraceConfig {
			c := withLogCallTracer()
			c.NoRefunds = new(true)
			return c
		},
		"prestateTracer":          named("prestateTracer", ""),
		"prestateTracer diffMode": prestateDiffTracer,
		// The block-start system calls write the beacon roots storage that the override replaces.
		"prestateTracer diffMode, beacon roots storage overridden": func() *tracersConfig.TraceConfig {
			c := prestateDiffTracer()
			c.StateOverrides = &ethapi.StateOverrides{params.BeaconRootsAddress: {State: &map[common.Hash]common.Hash{}}}
			return c
		},
		"flatCallTracer": named("flatCallTracer", ""),
		"4byteTracer":    named("4byteTracer", ""),
	}
}

func rawBlock(t *testing.T, block *types.Block) hexutil.Bytes {
	t.Helper()
	raw, err := rlp.EncodeToBytes(block)
	require.NoError(t, err)
	return raw
}

// requireGasEntries checks a block trace entry by entry: used[i] is the gas the transaction must have used, or
// zero for one that must be refused with "gas limit reached".
func requireGasEntries(t *testing.T, out string, used []uint64) {
	t.Helper()
	var entries []struct {
		Result *struct {
			GasUsed hexutil.Uint64 `json:"gasUsed"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &entries))
	require.Len(t, entries, len(used))
	for i, entry := range entries {
		if used[i] == 0 {
			require.Nil(t, entry.Result, i)
			require.NotNil(t, entry.Error, i)
			require.Equal(t, rpc.ErrCodeDefault, entry.Error.Code, i)
			require.Equal(t, "tracing failed: gas limit reached", entry.Error.Message, i)
			continue
		}
		require.Nil(t, entry.Error, i)
		require.EqualValues(t, used[i], entry.Result.GasUsed, i)
	}
}

func traceOutput(t *testing.T, trace func(*jsonstream.Stream) error) string {
	t.Helper()
	out, err := streamedResult(trace)
	require.NoError(t, err)
	return string(out.([]byte))
}

// transferChain generates three blocks on cfg, one transfer each, for two testers that store none of them.
func transferChain(t *testing.T, cfg *chain.Config) (m, stored *execmoduletester.ExecModuleTester, pack *blockgen.ChainPack) {
	t.Helper()
	genesis := &types.Genesis{Config: cfg, Alloc: types.GenesisAlloc{testAddr: {Balance: big.NewInt(common.Ether)}}, Difficulty: uint256.NewInt(1)}
	m = execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(testKey))
	stored = execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(testKey))
	signer := types.LatestSignerForChainID(nil)
	pack, err := m.GenerateChain(3, func(_ int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(testAddr), common.Address{1}, uint256.NewInt(1), params.TxGas, uint256.NewInt(2*params.InitialBaseFee), nil), *signer, testKey)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	return m, stored, pack
}

func withHeader(t *testing.T, block *types.Block, change func(*types.Header)) hexutil.Bytes {
	t.Helper()
	header := types.CopyHeader(block.HeaderNoCopy())
	change(header)
	return rawBlock(t, block.WithSeal(header))
}

// requireInvalidParams checks that trace is refused as invalid params and writes nothing to the stream.
func requireInvalidParams(t *testing.T, trace func(*jsonstream.Stream) error, want string) {
	t.Helper()
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	err := trace(stream)
	require.ErrorContains(t, err, want)
	var rpcErr rpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
	require.NoError(t, stream.Flush())
	require.Empty(t, buf.Bytes())
}

// TestTraceBlockMatchesTraceBlockByHash pins that a stored block traced from its RLP gives the bytes of
// debug_traceBlockByHash.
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

// TestTraceBlockBodyPruned pins that a canonical block whose body the node no longer keeps is traced from its
// RLP on its parent: with the block out of the prune window and the state history of an archive node,
// debug_traceBlockByHash refuses it.
func TestTraceBlockBodyPruned(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	block := pack.Blocks[0]
	want := traceOutput(t, func(s *jsonstream.Stream) error {
		return newDebugApiForTest(m).TraceBlockByHash(m.Ctx, block.Hash(), nil, s)
	})
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		rawdb.DeleteBody(tx, block.Hash(), block.NumberU64())
		return nil
	}))
	api := newDebugApiForTest(m)
	api._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.ArchiveMode.History, Blocks: prune.Distance(1)})
	require.ErrorIs(t, api.TraceBlockByHash(m.Ctx, block.Hash(), nil, jsonstream.New(&bytes.Buffer{})), state.ErrPruned)
	require.Equal(t, want, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), nil, s) }))
}

// TestTraceBlockNotExecuted pins that a block whose header is canonical before it is executed, as during a
// sync, is traced on its parent: the history of its own transactions does not exist yet.
func TestTraceBlockNotExecuted(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack.Slice(0, 2)))
	executed, _ := rawTraceTestChain(t, false)
	require.NoError(t, executed.InsertChain(pack))
	top := pack.TopBlock
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		if err := rawdb.WriteHeader(tx, top.Header()); err != nil {
			return err
		}
		return rawdb.WriteCanonicalHash(tx, top.Hash(), top.NumberU64())
	}))
	want := traceOutput(t, func(s *jsonstream.Stream) error {
		return newDebugApiForTest(executed).TraceBlockByHash(executed.Ctx, top.Hash(), nil, s)
	})
	got := traceOutput(t, func(s *jsonstream.Stream) error {
		return newDebugApiForTest(m).TraceBlock(m.Ctx, rawBlock(t, top), nil, s)
	})
	require.Equal(t, want, got)
}

// TestTraceBlockNotStored traces each block as the next one on the head, and a sibling of a stored block,
// against the by-hash trace of the same block on a node that imported it. The sibling's transfer leaves the
// sender another balance for the last transaction, and its second probe call reads the first one's writes, so
// neither the stored block's history nor parallel replay can give its answer.
func TestTraceBlockNotStored(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	sm, siblingPack := rawTraceTestChain(t, true)
	require.NoError(t, sm.InsertChain(siblingPack))
	siblingAPI := newDebugApiForTest(sm)
	sibling := siblingPack.TopBlock
	require.NotEqual(t, pack.TopBlock.Hash(), sibling.Hash())
	withReplayCPUs(t, 16)

	requireSameTrace := func(block *types.Block) {
		api := newDebugApiForTest(m)
		for name, config := range rawTraceConfigs() {
			want := traceOutput(t, func(s *jsonstream.Stream) error {
				return siblingAPI.TraceBlockByHash(sm.Ctx, block.Hash(), config(), s)
			})
			got := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), config(), s) })
			require.Equal(t, want, got, "%s, block %d", name, block.NumberU64())
		}
	}
	for i, block := range siblingPack.Blocks {
		requireSameTrace(block) // the next block on the head
		require.NoError(t, m.InsertChain(pack.Slice(i, i+1)))
	}
	requireSameTrace(sibling) // a sibling of the stored block 3
}

// TestTraceBlockErrors pins the answer to input that cannot be traced; nothing is written to the stream.
func TestTraceBlockErrors(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	top := pack.TopBlock
	raw := rawBlock(t, top)
	parent := pack.Blocks[1].HeaderNoCopy()

	for _, tc := range []struct {
		name         string
		encodedBlock hexutil.Bytes
		code         int
		want         string
	}{
		{"empty", hexutil.Bytes{}, rpc.ErrCodeDefault, "could not decode block: EOF"},
		{"truncated", raw[:len(raw)-1], rpc.ErrCodeDefault, "could not decode block: rlp: value size exceeds available input length"},
		{"trailing byte", append(append(hexutil.Bytes{}, raw...), 0x80), rpc.ErrCodeDefault, "could not decode block: rlp: input contains more than one value"},
		{"genesis", rawBlock(t, m.Genesis), rpc.ErrCodeDefault, "block not found: 0x0000000000000000000000000000000000000000000000000000000000000000"},
		{"unknown parent", withHeader(t, top, func(h *types.Header) { h.ParentHash = common.Hash{0xaa} }), rpc.ErrCodeDefault, "block not found: 0xaa00000000000000000000000000000000000000000000000000000000000000"},
		{"number below parent+1", withHeader(t, top, func(h *types.Header) { h.Number.SetUint64(2) }), rpc.ErrCodeInvalidParams, "invalid block number"},
		{"number above parent+1", withHeader(t, top, func(h *types.Header) { h.Number.SetUint64(4) }), rpc.ErrCodeInvalidParams, "invalid block number"},
		// 2^64 + 3: its low 64 bits are parent+1.
		{"number above 2^64", withHeader(t, top, func(h *types.Header) { h.Number.Add(new(uint256.Int).Lsh(uint256.NewInt(1), 64), uint256.NewInt(3)) }), rpc.ErrCodeInvalidParams, "invalid block number"},
		{"gas limit off the parent's", withHeader(t, top, func(h *types.Header) { h.GasLimit = 2 * parent.GasLimit }), rpc.ErrCodeInvalidParams, fmt.Sprintf("invalid gas limit: have %d, want %d +-= %d", 2*parent.GasLimit, parent.GasLimit, parent.GasLimit/1024-1)},
		{"excess blob gas off the parent's", withHeader(t, top, func(h *types.Header) { h.ExcessBlobGas = new(uint64(math.MaxUint64)) }), rpc.ErrCodeInvalidParams, "invalid excessBlobGas: have 18446744073709551615, want 0"},
		{"baseFee zero", withHeader(t, top, func(h *types.Header) { h.BaseFee = new(uint256.Int) }), rpc.ErrCodeInvalidParams, fmt.Sprintf("invalid baseFee: have 0, want %s, parentBaseFee %s, parentGasUsed %d", top.BaseFee(), parent.BaseFee, parent.GasUsed)},
		{"time of the parent", withHeader(t, top, func(h *types.Header) { h.Time = parent.Time }), rpc.ErrCodeInvalidParams, "timestamp older than parent"},
		// It would start as a proof-of-work block, without the beacon root and block hash system calls.
		{"difficulty after the merge", withHeader(t, top, func(h *types.Header) { h.Difficulty.SetUint64(1) }), rpc.ErrCodeInvalidParams, "invalid difficulty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			err := api.TraceBlock(m.Ctx, tc.encodedBlock, nil, stream)
			require.EqualError(t, err, tc.want)
			code := rpc.ErrCodeDefault // the server's code for an error without one
			if rpcErr, ok := errors.AsType[rpc.Error](err); ok {
				code = rpcErr.ErrorCode()
			}
			require.Equal(t, tc.code, code)
			require.NoError(t, stream.Flush())
			require.Empty(t, buf.Bytes())
		})
	}

	t.Run("parent not canonical", func(t *testing.T) {
		_, siblingPack := rawTraceTestChain(t, true)
		withReplayCPUs(t, 16)
		prestate := rawTraceConfigs()["prestateTracer"]
		canonical := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlockByHash(m.Ctx, top.Hash(), prestate(), s) })
		require.NoError(t, m.InsertChain(siblingPack))
		// The stored block is no longer canonical: the history at its height is the sibling's, whose transfer
		// leaves the sender another balance.
		require.Equal(t, canonical, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, prestate(), s) }))
		child := withHeader(t, top, func(h *types.Header) { h.ParentHash = top.Hash(); h.Number.SetUint64(4) })
		err := api.TraceBlock(m.Ctx, child, nil, jsonstream.New(&bytes.Buffer{}))
		require.EqualError(t, err, fmt.Sprintf("hash %x is not currently canonical", top.Hash()))
		var rpcErr rpc.Error
		require.ErrorAs(t, err, &rpcErr)
		require.Equal(t, rpc.ErrCodeInternalError, rpcErr.ErrorCode())
	})
}

// TestTraceBlockBeforeMerge traces blocks of a London proof-of-work chain whose merge is set at block 3 and at a
// far time. A block before both is traced as on a node that imported it, with the proof-of-work header rules
// except the clock, difficulty and seal and its transaction count checked; a block at either must pass the
// proof-of-stake header rules.
func TestTraceBlockBeforeMerge(t *testing.T) {
	cfg := mergeHeightChainConfig(3)
	cfg.LondonBlock = common.NewUint64(0)
	cfg.ShanghaiTime = common.NewUint64(1 << 40)
	m, stored, pack := transferChain(t, cfg)
	require.NoError(t, m.InsertChain(pack.Slice(0, 1)))
	require.NoError(t, stored.InsertChain(pack.Slice(0, 2)))
	block := pack.Blocks[1]
	require.False(t, block.HeaderNoCopy().Difficulty.IsZero())
	want := traceOutput(t, func(s *jsonstream.Stream) error {
		return newDebugApiForTest(stored).TraceBlockByHash(stored.Ctx, block.Hash(), nil, s)
	})
	api := newDebugApiForTest(m)
	require.Equal(t, want, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), nil, s) }))
	// Before Prague a transaction uses at least its 21,000 gas less the most it gets back, a fifth.
	requireTransactionCountLimit(t, api, block, types.LatestSignerForChainID(nil), withLogCallTracer(), params.TxGas-params.TxGas/params.RefundQuotientEIP3529)

	// A time past the node's clock is not refused: the block is not one to import.
	_, err := streamedResult(func(s *jsonstream.Stream) error {
		return api.TraceBlock(m.Ctx, withHeader(t, block, func(h *types.Header) { h.Time = uint64(time.Now().Add(time.Hour).Unix()) }), nil, s)
	})
	require.NoError(t, err)
	parentGas := pack.Blocks[0].GasLimit()
	for _, tc := range []struct {
		name         string
		api          *DebugAPIImpl
		encodedBlock hexutil.Bytes
		want         string
	}{
		{"number above parent+1", api, withHeader(t, block, func(h *types.Header) { h.Number.SetUint64(3) }), "invalid block number"},
		// The block context would panic on its blob gas price. The fields before it in the encoding come with it.
		{"blob gas fields", api, withHeader(t, block, func(h *types.Header) {
			h.WithdrawalsHash, h.BlobGasUsed, h.ExcessBlobGas = &empty.RootHash, new(uint64), new(uint64(math.MaxUint64))
		}), "invalid blobGasUsed before fork"},
		{"gas limit off the parent's", api, withHeader(t, block, func(h *types.Header) { h.GasLimit = 2 * parentGas }), fmt.Sprintf("invalid gas limit: have %d, want %d +-= %d", 2*parentGas, parentGas, parentGas/1024-1)},
		{"baseFee missing", api, withHeader(t, block, func(h *types.Header) { h.BaseFee = nil }), "header is missing baseFee"},
		{"baseFee zero", api, withHeader(t, block, func(h *types.Header) { h.BaseFee = new(uint256.Int) }), fmt.Sprintf("invalid baseFee: have 0, want %s", block.BaseFee())},
		{"time of the parent", api, withHeader(t, block, func(h *types.Header) { h.Time = pack.Blocks[0].Time() }), "timestamp older than parent"},
		{"time of the merge", api, withHeader(t, block, func(h *types.Header) { h.Time = 1 << 40 }), "invalid difficulty"},
		{"block of the merge", newDebugApiForTest(stored), rawBlock(t, pack.Blocks[2]), "invalid difficulty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireInvalidParams(t, func(s *jsonstream.Stream) error { return tc.api.TraceBlock(m.Ctx, tc.encodedBlock, nil, s) }, tc.want)
		})
	}
}

// TestTraceBlockAfterTerminalDifficulty traces blocks of a chain whose merge is set by its terminal total difficulty
// only, so the configuration marks a block as merged only from Shanghai on. Block 1 is the first proof-of-stake
// block, block 2 comes before Shanghai and block 3 after it; each is traced as on a node that imported it. A block
// on a proof-of-stake parent must pass the proof-of-stake header rules whatever its time.
func TestTraceBlockAfterTerminalDifficulty(t *testing.T) {
	cfg := chain.TestChainBerlinConfig.Copy()
	cfg.LondonBlock = common.NewUint64(0)
	cfg.TerminalTotalDifficulty, cfg.TerminalTotalDifficultyPassed = uint256.NewInt(1), true
	cfg.ShanghaiTime = common.NewUint64(25)
	m, stored, pack := transferChain(t, cfg)
	require.NoError(t, stored.InsertChain(pack))
	storedAPI, api := newDebugApiForTest(stored), newDebugApiForTest(m)
	for i, block := range pack.Blocks {
		require.True(t, block.HeaderNoCopy().Difficulty.IsZero(), i)
		require.Equal(t, i == 2, cfg.IsShanghai(block.Time()), i)
		want := traceOutput(t, func(s *jsonstream.Stream) error { return storedAPI.TraceBlockByHash(stored.Ctx, block.Hash(), nil, s) })
		require.Equal(t, want, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, rawBlock(t, block), nil, s) }), i)
		require.NoError(t, m.InsertChain(pack.Slice(i, i+1)))
	}

	for _, tc := range []struct {
		name         string
		encodedBlock hexutil.Bytes
		want         string
	}{
		// Genesis reaches the terminal total difficulty, so its child is a proof-of-stake block.
		{"difficulty on the terminal block", withHeader(t, pack.Blocks[0], func(h *types.Header) { h.Difficulty.SetUint64(1) }), "invalid difficulty"},
		{"difficulty before Shanghai", withHeader(t, pack.Blocks[1], func(h *types.Header) { h.Difficulty.SetUint64(1) }), "invalid difficulty"},
		// Without the check it is traced with the rules before Shanghai on the state after it.
		{"time before the parent's", withHeader(t, pack.Blocks[2], func(h *types.Header) { h.Time = 1 }), "timestamp older than parent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireInvalidParams(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, tc.encodedBlock, nil, s) }, tc.want)
		})
	}
}

// TestTraceBlockZeroDifficultyBeforeTerminalDifficulty pins that a header with difficulty 0 on a proof-of-work
// parent before the merge is refused: the merge engine would start the block as proof-of-stake and skip the DAO
// fork balance move.
func TestTraceBlockZeroDifficultyBeforeTerminalDifficulty(t *testing.T) {
	cfg := mergeHeightChainConfig(3)
	cfg.LondonBlock = common.NewUint64(0)
	cfg.DAOForkBlock = common.NewUint64(2)
	refund := misc.DAORefundContract.Value()
	genesis := &types.Genesis{Config: cfg, Difficulty: uint256.NewInt(1), Alloc: types.GenesisAlloc{
		testAddr:                       {Balance: big.NewInt(common.Ether)},
		misc.DAODrainList()[0].Value(): {Balance: big.NewInt(common.Ether)},
	}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(testKey), execmoduletester.WithEngine(merge.New(ethash.NewFaker())))
	signer := types.LatestSignerForChainID(nil)
	pack, err := m.GenerateChain(2, func(_ int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(b.TxNonce(testAddr), refund, uint256.NewInt(1), params.TxGas, uint256.NewInt(2*params.InitialBaseFee), nil), *signer, testKey)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack.Slice(0, 1)))
	api := newDebugApiForTest(m)
	block := pack.Blocks[1]
	out := traceOutput(t, func(s *jsonstream.Stream) error {
		return api.TraceBlock(m.Ctx, rawBlock(t, block), rawTraceConfigs()["prestateTracer"](), s)
	})
	var entries []struct {
		Result map[common.Address]struct {
			Balance string `json:"balance"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &entries))
	require.Equal(t, "0xde0b6b3a7640001", entries[0].Result[refund].Balance, "the DAO fork moves the drained balance")

	requireInvalidParams(t, func(s *jsonstream.Stream) error {
		return api.TraceBlock(m.Ctx, withHeader(t, block, func(h *types.Header) { h.Difficulty.Clear() }), nil, s)
	}, "terminal total difficulty not reached")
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

// TestTraceBlockGasLimit pins that the transactions of a supplied block share its gas and blob gas limits as in
// block execution: the first one that asks for more than the earlier ones left gets its error in its own entry, and
// the rest are not traced, since the block is invalid from there. Block overrides do not move the limit. A block
// with more transactions than its gas limit fits at the least gas a transaction uses is refused.
func TestTraceBlockGasLimit(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := newDebugApiForTest(m)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	top := pack.TopBlock
	// Every transaction has its own sender, so one that cannot run leaves no nonce gap. Each is an endless loop
	// that uses all its gas.
	loop := func(gas uint64) types.Transaction {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		txn, err := types.SignTx(types.NewContractCreation(0, uint256.NewInt(0), gas, uint256.NewInt(0), program.New().Op(vm.JUMPDEST).Push(0).Op(vm.JUMP).Bytes()), *signer, key)
		require.NoError(t, err)
		return txn
	}
	left := top.GasLimit() - 3*params.MaxTxnGasLimit
	require.Less(t, left, uint64(params.MaxTxnGasLimit)) // the fourth loop must not fit
	gas := []uint64{params.MaxTxnGasLimit, params.MaxTxnGasLimit, params.MaxTxnGasLimit, left + 1, left}
	txns := make([]types.Transaction, len(gas))
	for i := range txns {
		txns[i] = loop(gas[i])
	}
	raw := rawBlock(t, types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: txns, Withdrawals: top.Withdrawals()}, nil))
	overridden := withLogCallTracer()
	overridden.BlockOverrides = &ethapi.BlockOverrides{GasLimit: new(hexutil.Uint64(math.MaxUint64))}
	for _, config := range []*tracersConfig.TraceConfig{withLogCallTracer(), overridden} {
		out := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, config, s) })
		requireGasEntries(t, out, []uint64{params.MaxTxnGasLimit, params.MaxTxnGasLimit, params.MaxTxnGasLimit, 0})
	}

	// The block's blob gas is there as well: the blob transactions fit until one does not.
	to := common.Address{0x30}
	maxBlobs := m.ChainConfig.GetMaxBlobsPerBlock(top.Time())
	blobsPerTxn := min(params.MaxBlobsPerTxn, maxBlobs)
	blobTxns := make([]types.Transaction, maxBlobs/blobsPerTxn+2)
	for i := range blobTxns {
		var err error
		blobTxns[i], err = types.SignTx(&types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: 4 + uint64(i), GasLimit: 100_000, To: &to},
				ChainID:  *m.ChainConfig.ChainID, FeeCap: *uint256.NewInt(10_000_000_000),
			},
			MaxFeePerBlobGas: *uint256.NewInt(10_000_000_000), BlobVersionedHashes: slices.Repeat([]common.Hash{{1}}, int(blobsPerTxn)),
		}, *signer, m.Key)
		require.NoError(t, err)
	}
	raw = rawBlock(t, types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: blobTxns, Withdrawals: top.Withdrawals()}, nil))
	out := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, withLogCallTracer(), s) })
	require.Equal(t, len(blobTxns)-1, strings.Count(out, `"txHash"`))
	require.Equal(t, 1, strings.Count(out, `"error"`))
	require.True(t, strings.HasSuffix(out, fmt.Sprintf(`"error":{"code":%d,"message":"tracing failed: blob gas limit reached"}}]`, rpc.ErrCodeDefault)), out)

	// From Amsterdam on a transaction uses at least 12,000 gas of the block.
	requireTransactionCountLimit(t, api, top, signer, withLogCallTracer(), params.TxBaseEIP2780)
}

// requireTransactionCountLimit pins that a block on the parent of top, traced with config, may have as many
// transactions as its gas limit fits at minTxBlockGas each, and that one more is refused before anything is
// traced. The transactions have nonce gaps, so they are answered without using any gas.
func requireTransactionCountLimit(t *testing.T, api *DebugAPIImpl, top *types.Block, signer *types.Signer, config *tracersConfig.TraceConfig, minTxBlockGas uint64) {
	t.Helper()
	limit := top.GasLimit() / minTxBlockGas
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	txns := make([]types.Transaction, limit+1)
	for i := range txns {
		txns[i], err = types.SignTx(types.NewTransaction(uint64(i)+1, common.Address{0x30}, uint256.NewInt(0), params.TxGas, uint256.NewInt(0), nil), *signer, key)
		require.NoError(t, err)
	}
	withTxns := func(txns []types.Transaction) hexutil.Bytes {
		return rawBlock(t, types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: txns, Withdrawals: top.Withdrawals()}, nil))
	}
	out := traceOutput(t, func(s *jsonstream.Stream) error {
		return api.TraceBlock(t.Context(), withTxns(txns[:limit]), config, s)
	})
	require.Equal(t, int(limit), strings.Count(out, `"txHash"`))
	requireInvalidParams(t, func(s *jsonstream.Stream) error { return api.TraceBlock(t.Context(), withTxns(txns), config, s) },
		fmt.Sprintf("gas limit reached: %d transactions use at least %d gas each", limit+1, minTxBlockGas))
}

// Block 1 of Chiado and of Gnosis, as debug_getRawBlock gives them on the two chains.
const (
	chiadoBlock1 = "0xf903b8f90246a0ada44fd8d2ecab8b08f256af07ad3e777f17fb434f8f8e678b312f576212ba9aa01dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d493479414747a698ec1227e6753026c08b29b4d5d3bc484a0efd3b0f32dab87a4d5edd55edda70709c0dffbb8d47ccde016e8f8e9a5226ef2a06fd14e272abbfcb54f0f661f80b62b3af58b476c30cc2110fa246773ed876bbfa04c31bb4980e096427df1cb6867fd99d65c9c81c1d03409cbcf7f0d43e40c59fcb901000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000090ffffffffffffffffffffffffec2a080c0183bebc208303f4f784632dd7bf9cdb830303058c4f70656e457468657265756d86312e35392e30826c698413d5f7f3b841f6cf97809f43f8b17b6f0fe29c831b7f54a7fc038c9216c4f969df3a3d58be362903f6bf1e12fed37f1ae8f834b66cd05f9546591ad78eb0f18751f13c68ab580184342770c0f9016bf90168808083186a0094300000000000000000000000000000000000000180b901040b61ba851549ef4036edb2863bce3aa29e6fbc4c8fbf4248e0b0760f7ece8337de1d747e00000000000000000000000000000000000000000000000000000000000000400000000000000000000000000000000000000000000000000000000000000091041d529418eaa52ee00bd8c4a86ac247ae235eb96ae4761feb005234d9986b20f861ecda9ef38fe573030a32f571486512e29556317f85b6449513561072e1b6377b2781865d5a897ab6d90b4cfc243235096795a2e8210e0a74d012f621f8911a20bf77cad7f289d03898014f0912b8a864559bcb31e84cc8f5b5586ba62e1fd2a5109e9c851344848dbb7cf17dbd6c7e000000000000000000000000000000824fd3a041365a9be1f0736b169757fe4d50fe2fd25330f24dcb075f6b12ec927e188b9fa0676b4fc8841c534ac8a293bd3d364e8ea9d2eb9d7b3c4b70c2f6c00a7d645909c0"
	gnosisBlock1 = "0xf90246f90241a04f1dd23188aab3a76b463e4af801b52b1248ef073c648cbdc4c9333d3da79756a01dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d4934794cace5b3c29211740e595850e80478416ee77ca21a040cf4430ecaa733787d1a65154a3b9efb560c95d9e324a23b97f0609b539133ba056e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421a056e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421b901000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000090ffffffffffffffffffffffffeda7455a018398968080845bbba5399fde830201018f5061726974792d457468657265756d86312e32392e30826c69841258baa5b841c35e9f8ac05c69d8c36af2cb8b7bb3beda5945e8367fec758c459d32f9ddc183206bad888ebd7addaa6e3f00593100a628c5e86ca80ebe48d4fc831dd36f825d01c0c0"
)

// TestTraceBlockAuRaBlock1 traces the real block 1 of the two AuRa chains. Before it is stored it is refused:
// AuRa stores the genesis epoch when block 1 starts, and the header would be the caller's. Once stored it is
// traced as debug_traceBlockByHash traces it, without the header checks of a block that is not stored: the gas
// limit contract of Chiado moved block 1 from the 10,000,000 gas of genesis to 12,500,000.
func TestTraceBlockAuRaBlock1(t *testing.T) {
	for name, tc := range map[string]struct {
		genesis *types.Genesis
		raw     hexutil.Bytes
		want    string
	}{
		"chiado": {chainspec.ChiadoGenesisBlock(), hexutil.MustDecode(chiadoBlock1), `"gasUsed":"0x3f4f7"`},
		"gnosis": {chainspec.GnosisGenesisBlock(), hexutil.MustDecode(gnosisBlock1), "[]"},
	} {
		t.Run(name, func(t *testing.T) {
			consensusDB := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
			engine, err := aura.NewAuRa(tc.genesis.Config.Aura, consensusDB)
			require.NoError(t, err)
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(tc.genesis), execmoduletester.WithEngine(engine))
			api := newDebugApiForTest(m)

			requireInvalidParams(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, tc.raw, nil, s) },
				"block 1 of an AuRa chain is traceable only as the stored canonical block")
			require.NoError(t, consensusDB.View(m.Ctx, func(tx kv.Tx) error {
				epoch, err := rawdb.ReadEpoch(tx, 0, m.Genesis.Hash())
				require.Empty(t, epoch)
				return err
			}))

			block := new(types.Block)
			require.NoError(t, rlp.DecodeBytes(tc.raw, block))
			require.NoError(t, m.InsertChain(&blockgen.ChainPack{Headers: []*types.Header{block.Header()}, Blocks: types.Blocks{block}, Receipts: make([]types.Receipts, 1), TopBlock: block}))
			byHash := traceOutput(t, func(s *jsonstream.Stream) error {
				return api.TraceBlockByHash(m.Ctx, block.Hash(), withLogCallTracer(), s)
			})
			require.Contains(t, byHash, tc.want)
			raw := traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, tc.raw, withLogCallTracer(), s) })
			require.Equal(t, byHash, raw)
		})
	}
}

// TestTraceBlockAuRaGasLimitContract pins that a Chiado block after block 1 has its gas limit checked against the
// gas limit contract, as AuRa checks it, and not against the parent's.
func TestTraceBlockAuRaGasLimitContract(t *testing.T) {
	genesis := chainspec.ChiadoGenesisBlock()
	engine, err := aura.NewAuRa(genesis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithEngine(engine))
	block1 := new(types.Block)
	require.NoError(t, rlp.DecodeBytes(hexutil.MustDecode(chiadoBlock1), block1))
	require.NoError(t, m.InsertChain(&blockgen.ChainPack{Headers: []*types.Header{block1.Header()}, Blocks: types.Blocks{block1}, Receipts: make([]types.Receipts, 1), TopBlock: block1}))
	header := types.CopyHeader(block1.HeaderNoCopy())
	header.ParentHash, header.Number, header.Time, header.TxHash = block1.Hash(), *uint256.NewInt(2), block1.Time()+5, empty.RootHash
	header.GasLimit, header.BaseFee = block1.GasLimit()/2, misc.CalcBaseFee(genesis.Config, block1.HeaderNoCopy())
	err = newDebugApiForTest(m).TraceBlock(m.Ctx, rawBlock(t, types.NewBlockWithHeader(header, nil)), nil, jsonstream.New(&bytes.Buffer{}))
	require.ErrorContains(t, err, "block gas limit doesn't match BlockGasLimitContract with AuRa")
}

// TestTraceBlockNoRefundsOverriddenFork pins that before Amsterdam a transaction gives back the gas it does not use
// to the gas limit the transactions share, and the first one that does not fit ends the trace. So NoRefunds is
// refused there: a block that a block override moves into Amsterdam is traced. From Prague on a transaction uses at
// least its 21,000 gas of the block, and 12,000 in a block moved into Amsterdam.
func TestTraceBlockNoRefundsOverriddenFork(t *testing.T) {
	amsterdam := uint64(1 << 40)
	cfg := chain.AllProtocolChanges.Copy()
	cfg.OsakaTime = &amsterdam // a transaction may ask for the whole gas limit
	cfg.AmsterdamTime = &amsterdam
	m, _, _ := systemContractsGenesis(t, cfg)
	pack, err := m.GenerateChain(2, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack.Slice(0, 1)))
	next := pack.TopBlock
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	// Each is a transfer to its own new sender, which uses 21,000 gas. The second fits only in what the first gave
	// back; the third does not fit, so the fourth is not traced.
	txns := make([]types.Transaction, 4)
	for i, gas := range []uint64{next.GasLimit(), next.GasLimit() - params.TxGas, next.GasLimit(), params.TxGas} {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		txns[i], err = types.SignTx(types.NewTransaction(0, crypto.PubkeyToAddress(key.PublicKey), uint256.NewInt(0), gas, uint256.NewInt(0), nil), *signer, key)
		require.NoError(t, err)
	}
	raw := rawBlock(t, types.NewBlockFromNetwork(next.HeaderNoCopy(), &types.Body{Transactions: txns, Withdrawals: next.Withdrawals()}, nil))
	api := newDebugApiForTest(m)
	requireGasEntries(t, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, withLogCallTracer(), s) }), []uint64{params.TxGas, params.TxGas, 0})
	config := withLogCallTracer()
	config.NoRefunds = new(true)
	requireInvalidParams(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, config, s) },
		"NoRefunds is not supported before Amsterdam for a block traced on its parent")
	config.BlockOverrides = &ethapi.BlockOverrides{Time: new(hexutil.Uint64(amsterdam))}
	refunds := withLogCallTracer()
	refunds.BlockOverrides = config.BlockOverrides
	// A transfer gets no refund, so the trace without refunds is the trace with them.
	require.Equal(t, traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, refunds, s) }),
		traceOutput(t, func(s *jsonstream.Stream) error { return api.TraceBlock(m.Ctx, raw, config, s) }))
	requireTransactionCountLimit(t, api, next, signer, withLogCallTracer(), params.TxGas)
	requireTransactionCountLimit(t, api, next, signer, refunds, params.TxBaseEIP2780)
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

// TestTraceBlockDeadline pins that the whole request ends at the server's EVM timeout, when it fires in the last
// transaction and when it fires in an earlier one, after which no transaction is traced. Each transaction hashes
// 64 KiB at a time, which takes far longer than the timeout.
func TestTraceBlockDeadline(t *testing.T) {
	m, pack := rawTraceTestChain(t, false)
	require.NoError(t, m.InsertChain(pack))
	api := NewPrivateDebugAPI(NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs, EvmCallTimeout: 5 * time.Millisecond}), m.DB, nil, &rpccfg.DebugApiConfig{})
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	loop := program.New().Op(vm.JUMPDEST).Push(0xffff).Push(0).Op(vm.KECCAK256).Op(vm.POP).Push(0).Op(vm.JUMP).Bytes()
	txns := make([]types.Transaction, 2)
	for i := range txns {
		txns[i], err = types.SignTx(types.NewContractCreation(uint64(i), uint256.NewInt(0), params.MaxTxnGasLimit, uint256.NewInt(0), loop), *signer, key)
		require.NoError(t, err)
	}
	top := pack.TopBlock
	for n := 1; n <= len(txns); n++ {
		block := types.NewBlockFromNetwork(top.HeaderNoCopy(), &types.Body{Transactions: txns[:n], Withdrawals: top.Withdrawals()}, nil)
		var buf bytes.Buffer
		stream := jsonstream.New(&buf)
		err = api.TraceBlock(m.Ctx, rawBlock(t, block), withLogCallTracer(), stream)
		require.EqualError(t, err, "execution aborted (timeout = 5ms)", n)
		require.NoError(t, stream.Flush())
		require.NotContains(t, buf.String(), txns[1].Hash().Hex(), n)
	}
}
