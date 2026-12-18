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

package tools

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/protocol"
	eezrules "github.com/erigontech/erigon/eez/rules"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

type logReader struct {
	l1.ChainReader
	logs []*types.Log
}

func (r *logReader) Head(context.Context) (*l1.Header, error) { return &l1.Header{Number: 30}, nil }

func (r *logReader) Logs(_ context.Context, from, to uint64, _ common.Address, _ [][]common.Hash) ([]*types.Log, error) {
	var out []*types.Log
	for _, l := range r.logs {
		if uint64(l.BlockNumber) >= from && uint64(l.BlockNumber) <= to {
			out = append(out, l)
		}
	}
	return out, nil
}

func performed(block uint64, index uint, root common.Hash) *types.Log {
	return &types.Log{
		BlockNumber: hexutil.Uint64(block), TxIndex: 1, Index: hexutil.Uint(index),
		Topics: []common.Hash{protocol.L2ExecutionPerformedTopic, common.BigToHash(common.Big2)},
		Data:   append(root[:], make([]byte, 32)...),
	}
}

// A settlement that applies its anchor and one effect logs two roots: the
// Sync block with its pure transactions, which no node keeps, and the Sync
// block L1 settled. An anchor-only settlement logs B's root again. The
// settlement before the newest one is A's.
func TestTipStartCountsSettlements(t *testing.T) {
	a, b0, b1 := common.HexToHash("0xa"), common.HexToHash("0xb0"), common.HexToHash("0xb1")
	canonical := map[common.Hash]string{a: "0x64", b1: "0x6e"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		var q struct {
			ID     json.RawMessage `json:"id"`
			Params []any           `json:"params"`
		}
		if err := json.Unmarshal(body, &q); err != nil || len(q.Params) == 0 {
			http.Error(w, "malformed request", http.StatusBadRequest)
			return
		}
		result := "null"
		if n, ok := canonical[common.HexToHash(q.Params[0].(string))]; ok {
			result = `{"number":"` + n + `"}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(q.ID) + `,"result":` + result + `}`))
	}))
	defer srv.Close()
	ref, err := DialReference(t.Context(), srv.URL, log.New())
	require.NoError(t, err)
	defer ref.Close()

	reader := &logReader{logs: []*types.Log{performed(10, 3, a), performed(20, 3, b0), performed(20, 4, b1)}}
	l2 := &config.L2Config{RollupID: 2, RegistryDeployBlock: 1}
	start, err := tipStart(t.Context(), reader, l2, ref, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(100), start)
	start, err = tipStart(t.Context(), reader, l2, ref, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(110), start)
	_, err = tipStart(t.Context(), reader, l2, ref, 2)
	require.Error(t, err)

	reader.logs = append(reader.logs, performed(25, 3, b1))
	start, err = tipStart(t.Context(), reader, l2, ref, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(100), start)
}

// Derivation gives a native transaction the cap; the block holds it at the
// gas left at its position.
func TestSameBlockNativeGas(t *testing.T) {
	native := func(gas uint64, input byte) types.Transaction {
		tx, err := systemtx.NewNative(protocol.NativeTx{ChainID: 699169, SourceHash: common.Hash{7}, GasLimit: gas, To: protocol.RollupXEEZL2Address, Input: []byte{input}})
		require.NoError(t, err)
		return tx
	}
	ref := types.NewBlock(&types.Header{Number: *uint256.NewInt(5), GasLimit: 30_000_000}, []types.Transaction{native(1_000_000, 1)}, nil, nil, nil, nil)
	in := deriver.HeaderInputs{Number: 5, GasLimit: 30_000_000}
	require.NoError(t, sameBlock(ref.HeaderNoCopy(), ref.Transactions(), in, []types.Transaction{native(protocol.NativeTxGasCap, 1)}))
	require.ErrorContains(t, sameBlock(ref.HeaderNoCopy(), ref.Transactions(), in, []types.Transaction{native(protocol.NativeTxGasCap, 2)}), "transaction 0")
}

// A resumed settlement appends to the Sync block an earlier one settled: the
// earlier derivation builds a prefix of the reference's block on its
// witness, and the later one rebuilds that block on the same parent.
func TestRefChainInterimBlock(t *testing.T) {
	systemtx.Register()
	win, err := testfixtures.LoadWindow("native-devnet-mixed-210")
	require.NoError(t, err)
	blocks := make([]*types.Block, len(win.Blocks))
	for i := range win.Blocks {
		blocks[i] = new(types.Block)
		require.NoError(t, rlp.DecodeBytes(win.Blocks[i].RLP, blocks[i]))
	}
	last := len(blocks) - 1
	parent, block := blocks[last-1], blocks[last]
	cfg := new(chain.Config)
	require.NoError(t, json.Unmarshal(win.ChainConfig, cfg))
	interval, l1Time := testfixtures.WindowTiming(win.Name)
	cfg.L2 = &config.L2Config{RollupID: 1, L1ChainID: 7331, Registry: common.HexToAddress("0x01"), BlockInterval: interval, L1BlockTime: l1Time, BlockGasLimit: block.GasLimit()}
	engine, err := eezrules.New(cfg)
	require.NoError(t, err)

	rec := NewRecording()
	number, err := json.Marshal(hexutil.Uint64(block.NumberU64()))
	require.NoError(t, err)
	for method, result := range map[string]any{"debug_getRawBlock": hexutil.Bytes(win.Blocks[last].RLP), "debug_executionWitness": win.Blocks[last].Witness} {
		answer, err := json.Marshal(map[string]any{"result": result})
		require.NoError(t, err)
		rec.RPC["reference "+method+" ["+string(number)+"]"] = []json.RawMessage{answer}
	}
	srv := httptest.NewServer(rec.Replay("reference"))
	defer srv.Close()
	ref, err := DialReference(t.Context(), srv.URL, log.New())
	require.NoError(t, err)
	defer ref.Close()
	c := &refChain{ref: ref, config: cfg, engine: engine, blocks: map[uint64]*types.Block{parent.NumberU64(): parent}, receipts: map[common.Hash]types.Receipts{}, head: parent.Header()}

	h := block.HeaderNoCopy()
	in := deriver.HeaderInputs{Number: h.Number.Uint64(), ParentHash: h.ParentHash, Time: h.Time, Coinbase: h.Coinbase, Extra: h.Extra, GasLimit: h.GasLimit, MixDigest: h.MixDigest}
	txs := block.Transactions()
	extend := func(txs []types.Transaction) (*types.BlockWithReceipts, error) {
		return c.Extend(t.Context(), parent.Header(), in, txs, common.Hash{}, common.Hash{})
	}
	_, err = extend(txs[1:2])
	require.ErrorIs(t, err, ErrTipMismatch, "not a prefix")

	for _, n := range []int{2, 4} {
		interim, err := extend(txs[:n])
		require.NoError(t, err)
		require.NotEqual(t, block.Hash(), interim.Block.Hash())
		require.Len(t, interim.Block.Transactions(), n)
		at, ok, err := c.CanonicalNumber(t.Context(), interim.Block.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, block.NumberU64(), at)
		_, err = c.Nonce(t.Context(), block.NumberU64(), protocol.SystemAddress)
		require.ErrorContains(t, err, "interim block")
	}
	built, err := extend(txs)
	require.NoError(t, err)
	require.Equal(t, block.Hash(), built.Block.Hash())
	_, err = extend(txs)
	require.ErrorIs(t, err, ErrTipMismatch, "the reference's block is final")
}
