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
	"context"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

type blockHashReader struct {
	dbservices.FullBlockReader
	missing uint64
	hashes  []uint64
}

func (r *blockHashReader) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	r.hashes = append(r.hashes, number)
	if number != 0 && number == r.missing {
		return common.Hash{}, false, nil
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

func TestDebugTraceBlockHashReadsCanonicalHashOnce(t *testing.T) {
	const head = 40
	contract := common.HexToAddress("0xc0de")
	var code hexutil.Bytes
	for i, number := range []byte{1, 2, 1, head - 1, head} {
		code = append(code, byte(vm.PUSH1), number, byte(vm.BLOCKHASH), byte(vm.PUSH1), byte(32*i), byte(vm.MSTORE))
	}
	code = append(code, byte(vm.PUSH1), 160, byte(vm.PUSH1), 0, byte(vm.RETURN))

	m := execmoduletester.New(t)
	var txHash common.Hash
	generated, err := m.GenerateChain(head, func(i int, block *blockgen.BlockGen) {
		if i != head-1 {
			return
		}
		tx, err := types.SignTx(&types.LegacyTx{
			CommonTx: types.CommonTx{To: &contract, GasLimit: 100_000},
			GasPrice: *uint256.NewInt(1_000_000_000),
		}, *types.LatestSigner(m.ChainConfig), m.Key)
		require.NoError(t, err)
		block.AddTx(tx)
		txHash = tx.Hash()
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	firstHash, secondHash, parentHash := generated.Blocks[0].Hash(), generated.Blocks[1].Hash(), generated.Blocks[head-1].ParentHash()

	for _, tc := range []struct {
		name   string
		number uint64
		want   [5]common.Hash
		hashes []uint64
	}{
		{name: "lowered number", number: 2, want: [5]common.Hash{0: firstHash, 2: firstHash}, hashes: []uint64{1}},
		{name: "raised number", number: head + 10, want: [5]common.Hash{firstHash, secondHash, firstHash, parentHash}, hashes: []uint64{1, 2}},
	} {
		want := common.Bytes2Hex(bytes.Join([][]byte{tc.want[0][:], tc.want[1][:], tc.want[2][:], tc.want[3][:], tc.want[4][:]}, nil))
		config := &tracersConfig.TraceConfig{
			BlockOverrides: &ethapi.BlockOverrides{Number: newBig(tc.number)},
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}},
		}
		trace := func(t *testing.T, run func(api *DebugAPIImpl, stream *jsonstream.Stream) error, result any) {
			api := newDebugApiForTest(m)
			reader := &blockHashReader{FullBlockReader: api._blockReader}
			api._blockReader = reader
			readGasTrace(t, result, func(stream *jsonstream.Stream) error { return run(api, stream) })
			hashes := slices.DeleteFunc(reader.hashes, func(number uint64) bool { return number == 0 || number == head })
			require.Equal(t, tc.hashes, hashes)
		}
		t.Run("transaction/"+tc.name, func(t *testing.T) {
			var got ethapi.ExecutionResult
			trace(t, func(api *DebugAPIImpl, stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			}, &got)
			require.Equal(t, want, common.Bytes2Hex(common.FromHex(got.ReturnValue)))
		})
		t.Run("missing hash/"+tc.name, func(t *testing.T) {
			api := newDebugApiForTest(m)
			api._blockReader = &blockHashReader{FullBlockReader: api._blockReader, missing: 1}
			var got struct {
				Failed     bool
				StructLogs []struct{ Op, Error string }
			}
			readGasTrace(t, &got, func(stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			})
			require.True(t, got.Failed)
			last := got.StructLogs[len(got.StructLogs)-1]
			require.Equal(t, "BLOCKHASH", last.Op)
			require.Equal(t, "canonical hash of block 1 not found", last.Error)
		})
		t.Run("block/"+tc.name, func(t *testing.T) {
			var got []struct{ Result ethapi.ExecutionResult }
			trace(t, func(api *DebugAPIImpl, stream *jsonstream.Stream) error {
				return api.TraceBlockByNumber(t.Context(), rpc.BlockNumber(head), config, stream)
			}, &got)
			require.Len(t, got, 1)
			require.Equal(t, want, common.Bytes2Hex(common.FromHex(got[0].Result.ReturnValue)))
		})
	}
}

func TestTraceBlockHashUsesStateViewOnRemoteReorg(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	contract := common.HexToAddress("0xc0de")
	storeUnderGrandparentHash := []byte{
		byte(vm.PUSH1), 2, byte(vm.NUMBER), byte(vm.SUB), byte(vm.BLOCKHASH), byte(vm.DUP1), byte(vm.DUP1), byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN),
	}
	m := execmoduletester.New(t, execmoduletester.WithKey(testKey), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc: types.GenesisAlloc{
			testAddr: {Balance: big.NewInt(common.Ether)},
			contract: {Code: storeUnderGrandparentHash, Balance: new(big.Int)},
		},
	}))
	generated, err := m.GenerateChain(3, func(i int, block *blockgen.BlockGen) {
		if i != 2 {
			return
		}
		tx, err := types.SignTx(types.NewTransaction(0, contract, new(uint256.Int), 100_000, uint256.NewInt(1), nil), *types.LatestSigner(m.ChainConfig), testKey)
		require.NoError(t, err)
		block.AddTxWithChain(func(_ common.Hash, number uint64) (*types.Header, error) {
			return block.PrevBlock(int(number) - 1).Header(), nil
		}, nil, tx)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	block := generated.Blocks[2]
	txHash := block.Transactions()[0].Hash()
	ancestors := []*types.Header{generated.Blocks[0].Header(), generated.Blocks[1].Header()}
	replacements := []*types.Header{generated.Blocks[0].Header(), generated.Blocks[1].Header()}
	replacements[0].Extra = []byte("replacement")
	replacements[1].ParentHash = replacements[0].Hash()
	setCanonical := func(headers []*types.Header) {
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
			for _, header := range headers {
				if err := rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, header := range replacements {
			if err := rawdb.WriteHeader(tx, header); err != nil {
				return err
			}
			if err := rawdb.WriteBody(tx, header.Hash(), header.Number.Uint64(), &types.Body{}); err != nil {
				return err
			}
		}
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))

	base := NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	debugAPI := func(db kv.TemporalRoDB) *DebugAPIImpl {
		return NewPrivateDebugAPI(base, db, nil, &rpccfg.DebugApiConfig{})
	}
	for _, tc := range []struct {
		name string
		call func(t *testing.T, db kv.TemporalRoDB) any
	}{
		{"debug_traceTransaction", func(t *testing.T, db kv.TemporalRoDB) any {
			var got ethapi.ExecutionResult
			readGasTrace(t, &got, func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceTransaction(t.Context(), txHash, nil, stream)
			})
			return got.ReturnValue
		}},
		{"debug_traceBlockByNumber", func(t *testing.T, db kv.TemporalRoDB) any {
			var got []struct{ Result ethapi.ExecutionResult }
			readGasTrace(t, &got, func(stream *jsonstream.Stream) error {
				return debugAPI(db).TraceBlockByNumber(t.Context(), rpc.BlockNumber(block.NumberU64()), nil, stream)
			})
			return got[0].Result.ReturnValue
		}},
		{"debug_intermediateRoots", func(t *testing.T, db kv.TemporalRoDB) any {
			roots, err := debugAPI(db).IntermediateRoots(t.Context(), block.Hash(), nil)
			require.NoError(t, err)
			return roots
		}},
		{"ots", func(t *testing.T, db kv.TemporalRoDB) any {
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			result, err := NewOtterscanAPI(base, db, 25).runTracer(t.Context(), tx, txHash, nil)
			require.NoError(t, err)
			return common.BytesToHash(result.ReturnData)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.call(t, m.DB)
			tx, err := m.DB.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			setCanonical(replacements)
			defer setCanonical(ancestors)
			require.Equal(t, want, tc.call(t, historyViewDB{TemporalRoDB: m.DB, tx: tx}))
		})
	}
}
