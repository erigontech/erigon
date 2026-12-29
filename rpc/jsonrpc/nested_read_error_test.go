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
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

type failFirstHeaderReader struct{ dbservices.FullBlockReader }

var errHeaderRead = errors.New("header read failed")

func (r failFirstHeaderReader) HeaderByNumber(ctx context.Context, tx kv.Getter, number uint64) (*types.Header, error) {
	if number == 1 {
		return nil, errHeaderRead
	}
	return r.FullBlockReader.HeaderByNumber(ctx, tx, number)
}

func (r failFirstHeaderReader) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	if number == 1 {
		return common.Hash{}, false, errHeaderRead
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

func TestNestedBlockHashReadErrorFailsCall(t *testing.T) {
	outer, inner := common.HexToAddress("0xc0de"), common.HexToAddress("0xc0df")
	innerCode := hexutil.Bytes{byte(vm.PUSH1), 1, byte(vm.BLOCKHASH), byte(vm.STOP)}
	outerCode := hexutil.Bytes{byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH20)}
	outerCode = append(outerCode, inner[:]...)
	outerCode = append(outerCode, byte(vm.PUSH2), 0x20, 0, byte(vm.CALL), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN))
	overrides := &ethapi.StateOverrides{accounts.InternAddress(outer): {Code: &outerCode}, accounts.InternAddress(inner): {Code: &innerCode}}
	m := execmoduletester.New(t)
	generated, err := m.GenerateChain(4, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(generated))
	latest := rpc.BlockNumberOrHashWithNumber(4)
	for _, want := range []error{nil, errHeaderRead} {
		reader := func(base *BaseAPI) {
			if want != nil {
				base._blockReader = failFirstHeaderReader{base._blockReader}
			}
		}
		t.Run(fmt.Sprintf("eth_call/%v", want), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			reader(api.BaseAPI)
			_, err := streamedResult(func(s *jsonstream.Stream) error {
				return api.Call(t.Context(), ethapi.CallArgs{To: &outer}, &latest, overrides, nil, s)
			})
			require.ErrorIs(t, err, want)
		})
		t.Run(fmt.Sprintf("eth_estimateGas/%v", want), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			reader(api.BaseAPI)
			_, err := api.EstimateGas(t.Context(), &ethapi.CallArgs{To: &outer}, &latest, overrides, nil)
			require.ErrorIs(t, err, want)
		})
	}
}
