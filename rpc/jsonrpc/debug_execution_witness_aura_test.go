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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// TestExecutionWitnessAuRa builds the witnesses of pre-merge AuRa blocks, across a validator set change, from several
// debug_executionWitness and eth_getWitness requests at once. Each request runs AuRa finalization on its own copy of
// the engine, so the engine serving them keeps its finality state and its epoch store, and an engine without epoch
// rows, as on a node that took the blocks from snapshots, gives the same witnesses as the one that executed them.
func TestExecutionWitnessAuRa(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	c.extend(t, a, b, a)
	blocks := c.head.Number.Uint64()

	witnesses := func(engine *aura.AuRa, parallel bool) []byte {
		base := newBaseApiForTest(c.m)
		base._engine = merge.New(engine)
		debugAPI, ethAPI := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}), newEthApiForTest(base, c.m.DB, nil, nil)
		results := make([]any, 2*blocks)
		var g errgroup.Group
		if !parallel {
			g.SetLimit(1)
		}
		for i := range results {
			block := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(uint64(i)/2 + 1))
			g.Go(func() (err error) {
				if i%2 == 0 {
					results[i], err = debugAPI.ExecutionWitness(t.Context(), block, nil)
				} else {
					results[i], err = ethAPI.GetWitness(t.Context(), block)
				}
				return err
			})
		}
		require.NoError(t, g.Wait())
		answer, err := json.Marshal(results)
		require.NoError(t, err)
		return answer
	}
	epochRows := func(db kv.RoDB) (n uint64) {
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			for _, table := range []string{kv.Epoch, kv.PendingEpoch} {
				count, err := tx.Count(table)
				if err != nil {
					return err
				}
				n += count
			}
			return nil
		}))
		return n
	}

	want := witnesses(c.engine, false)
	require.Equal(t, string(want), string(witnesses(c.engine, true)), "parallel requests on the engine that executed the blocks")
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	fresh, err := aura.NewAuRa(c.genesis.Config.Aura, db)
	require.NoError(t, err)
	require.Equal(t, string(want), string(witnesses(fresh, true)), "engine without epoch rows")
	require.Equal(t, aura.NewEpochManager(), fresh.EpochManager)
	require.Zero(t, epochRows(db))
}
