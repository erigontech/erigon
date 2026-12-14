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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// TestHeadWitnessesRemovalClosure builds each block's witness on a node
// without commitment history, from a pin taken at its parent: the witness
// verifies statelessly, holds every node of the legacy witness, and adds the
// removal closure's.
func TestHeadWitnessesRemovalClosure(t *testing.T) {
	previousAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = previousAssert })

	m, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx := context.Background()
	closure := NewHeadWitnesses(m.DB, m.BlockReader, m.Engine)
	legacy := &HeadWitnesses{api: NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})}

	added := 0
	for n := range chain.Length() {
		pin, err := closure.Pin(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(n), pin.Number())
		require.NoError(t, m.InsertChain(chain.Slice(n, n+1)))
		hash := chain.Blocks[n].Hash()

		got, err := closure.Build(ctx, pin, hash)
		require.NoError(t, err, "block %d", n+1)
		want, err := legacy.Build(ctx, pin, hash)
		require.NoError(t, err, "block %d", n+1)
		pin.Close()

		nodes := map[string]struct{}{}
		for _, node := range got.State {
			nodes[string(node)] = struct{}{}
		}
		for _, node := range want.State {
			require.Contains(t, nodes, string(node), "block %d: legacy node %x", n+1, []byte(node))
		}
		require.Equal(t, want.Codes, got.Codes)
		require.Equal(t, want.Keys, got.Keys)
		require.Equal(t, want.Headers, got.Headers)
		if len(got.State) > len(want.State) {
			added++
		}
	}
	require.Positive(t, added, "no block's removal closure adds a node")

	pin, err := closure.Pin(ctx)
	require.NoError(t, err)
	defer pin.Close()
	_, err = closure.Build(ctx, pin, chain.Blocks[0].Hash())
	require.ErrorContains(t, err, "not a child of the pinned head")
}

// TestHeadWitnessesValidated: the witness of a block validated and not yet
// committed equals the one built once it commits.
func TestHeadWitnessesValidated(t *testing.T) {
	m, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx := context.Background()
	w := NewHeadWitnesses(m.DB, m.BlockReader, m.Engine)
	for n := range chain.Length() {
		block := chain.Blocks[n]
		pin, err := w.Pin(ctx)
		require.NoError(t, err)
		_, err = m.ExecModule.InsertBlocks(ctx, []*types.Block{block})
		require.NoError(t, err)
		var got *ExecutionWitnessResult
		res, view, err := m.ExecModule.ValidateChainAndView(ctx, block, time.Second, func(blockTx kv.TemporalTx, parentState kv.TemporalGetter) error {
			got, err = w.Validated(ctx, blockTx, parentState, block.Hash())
			return err
		})
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, res.ValidationStatus, "block %d", n+1)
		require.NotNil(t, view, "block %d", n+1)
		require.NoError(t, view())
		require.NoError(t, m.InsertChain(chain.Slice(n, n+1)))
		want, err := w.Build(ctx, pin, block.Hash())
		require.NoError(t, err)
		pin.Close()
		require.Equal(t, [4][]hexutil.Bytes{want.State, want.Codes, want.Keys, want.Headers}, [4][]hexutil.Bytes{got.State, got.Codes, got.Keys, got.Headers}, "block %d", n+1)
	}
}
