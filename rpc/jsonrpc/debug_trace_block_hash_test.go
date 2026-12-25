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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

type headerByNumberCounter struct {
	dbservices.FullBlockReader
	reads int
}

func (r *headerByNumberCounter) HeaderByNumber(ctx context.Context, tx kv.Getter, number uint64) (*types.Header, error) {
	r.reads++
	return r.FullBlockReader.HeaderByNumber(ctx, tx, number)
}

func TestDebugTraceBlockHashReadsOneHeader(t *testing.T) {
	const head = 40
	contract := common.HexToAddress("0xc0de")
	var code hexutil.Bytes
	for i, number := range []byte{0, 0, head - 1, head} {
		code = append(code, byte(vm.PUSH1), number, byte(vm.BLOCKHASH), byte(vm.PUSH1), byte(32*i), byte(vm.MSTORE))
	}
	code = append(code, byte(vm.PUSH1), 128, byte(vm.PUSH1), 0, byte(vm.RETURN))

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
	genesisHash, parentHash := generated.Blocks[0].ParentHash(), generated.Blocks[head-1].ParentHash()

	for _, tc := range []struct {
		name   string
		number uint64
		want   [4]common.Hash
	}{
		{name: "lowered number", number: 1, want: [4]common.Hash{genesisHash, genesisHash}},
		{name: "raised number", number: head + 10, want: [4]common.Hash{genesisHash, genesisHash, parentHash}},
	} {
		want := common.Bytes2Hex(bytes.Join([][]byte{tc.want[0][:], tc.want[1][:], tc.want[2][:], tc.want[3][:]}, nil))
		config := &tracersConfig.TraceConfig{
			BlockOverrides: &ethapi.BlockOverrides{Number: newBig(tc.number)},
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &code}},
		}
		trace := func(t *testing.T, run func(api *DebugAPIImpl, stream *jsonstream.Stream) error, result any) {
			api := newDebugApiForTest(m)
			reader := &headerByNumberCounter{FullBlockReader: api._blockReader}
			api._blockReader = reader
			readGasTrace(t, result, func(stream *jsonstream.Stream) error { return run(api, stream) })
			require.Equal(t, 1, reader.reads, "headers read for two BLOCKHASH calls on one distant block")
		}
		t.Run("transaction/"+tc.name, func(t *testing.T) {
			var got ethapi.ExecutionResult
			trace(t, func(api *DebugAPIImpl, stream *jsonstream.Stream) error {
				return api.TraceTransaction(t.Context(), txHash, config, stream)
			}, &got)
			require.Equal(t, want, common.Bytes2Hex(common.FromHex(got.ReturnValue)))
		})
		t.Run("missing header/"+tc.name, func(t *testing.T) {
			api := newDebugApiForTest(m)
			api._blockReader = missingHeaderBlockReader{FullBlockReader: api._blockReader}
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
			require.Contains(t, last.Error, "not found")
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
