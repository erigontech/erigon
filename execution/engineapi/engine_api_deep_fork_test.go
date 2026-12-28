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

package engineapi_test

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	enginetypes "github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/node/ethconfig"
)

// A payload whose fork point is below the oldest unwindable block cannot be
// validated, so newPayload answers ACCEPTED and leaves the canonical chain as is.
func TestNewPayloadOnForkBelowUnwindableBlock(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	ctx := t.Context()
	genesis, key, err := engineapitester.DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	start := func() engineapitester.EngineApiTester {
		eat, err := engineapitester.InitialiseEngineApiTester(ctx, engineapitester.EngineApiTesterInitArgs{
			Logger: testlog.Logger(t, log.LvlError), DataDir: t.TempDir(),
			Genesis: genesis, CoinbaseKey: key, NoEmptyBlock1: true,
			// Changesets for every block, the default without batched commitments, leave no block below the unwind limit.
			EthConfigTweaker: func(cfg *ethconfig.Config) { cfg.Sync.AlwaysGenerateChangesets = false },
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, eat.Close()) })
		return eat
	}
	node := start()
	node.Run(t, func(ctx context.Context, t *testing.T, node engineapitester.EngineApiTester) {
		canonical := make([]*engineapitester.MockClPayload, 101)
		for i := range canonical {
			canonical[i], err = node.MockCl.BuildCanonicalBlock(ctx)
			require.NoError(t, err)
		}
		head := canonical[len(canonical)-1].ExecutionPayload.BlockHash
		minUnwindable := func() (n uint64) {
			require.NoError(t, node.ChainDB.ViewTemporal(ctx, func(tx kv.TemporalTx) (err error) {
				n, err = rawtemporaldb.CanUnwindToBlockNum(tx)
				return err
			}))
			return n
		}
		oldestForkPoint := minUnwindable()
		require.Greater(t, oldestForkPoint, uint64(2))

		fork := start()
		forkedAt := uint64(0)
		// forkFrom makes the fork node follow the canonical chain up to forkPoint
		// and build count blocks of another branch on it.
		forkFrom := func(forkPoint uint64, count int) []*engineapitester.MockClPayload {
			for _, p := range canonical[forkedAt:forkPoint] {
				_, err := fork.MockCl.InsertNewPayload(ctx, p)
				require.NoError(t, err)
			}
			forkedAt = forkPoint
			parent := canonical[forkPoint-1]
			require.NoError(t, fork.MockCl.UpdateForkChoice(ctx, parent))
			timestamp := parent.ExecutionPayload.Timestamp.Uint64() + 10
			branch := make([]*engineapitester.MockClPayload, count)
			for i := range branch {
				branch[i], err = fork.MockCl.BuildCanonicalBlock(ctx, engineapitester.WithTimestamp(timestamp))
				require.NoError(t, err)
				timestamp++
			}
			return branch
		}
		statuses := func(branch []*engineapitester.MockClPayload) []enginetypes.EngineStatus {
			result := make([]enginetypes.EngineStatus, len(branch))
			for i, p := range branch {
				status, err := node.MockCl.InsertNewPayload(ctx, p)
				require.NoError(t, err, "block %d", p.ExecutionPayload.BlockNumber)
				result[i] = status.Status
			}
			return result
		}
		accepted := func(n uint64) []enginetypes.EngineStatus {
			return slices.Repeat([]enginetypes.EngineStatus{enginetypes.AcceptedStatus}, int(n))
		}

		// Blocks 2-10 on block 1: the later ones are within the reorg depth of the head.
		deep := forkFrom(1, 9)
		require.Equal(t, accepted(9), statuses(deep))
		require.ErrorContains(t, node.MockCl.UpdateForkChoiceByHash(ctx, deep[len(deep)-1].ExecutionPayload.BlockHash), "Too deep reorg")

		// Both branches end at the oldest block newPayload validates by its distance to the head.
		firstValidated := uint64(len(canonical)) - ethconfig.Defaults.MaxReorgDepth + 1
		require.Greater(t, firstValidated, oldestForkPoint)
		belowOldest := forkFrom(oldestForkPoint-1, int(firstValidated-oldestForkPoint+1))
		require.Equal(t, accepted(firstValidated-oldestForkPoint+1), statuses(belowOldest))
		atOldest := forkFrom(oldestForkPoint, int(firstValidated-oldestForkPoint))
		require.Equal(t, append(accepted(firstValidated-oldestForkPoint-1), enginetypes.ValidStatus), statuses(atOldest))

		shallow := forkFrom(uint64(len(canonical)-1), 1)[0]
		require.Equal(t, []enginetypes.EngineStatus{enginetypes.ValidStatus}, statuses([]*engineapitester.MockClPayload{shallow}))
		invalid, err := node.MockCl.InsertNewPayload(ctx, engineapitester.TamperMockClPayloadStateRoot(shallow, common.HexToHash("0xbad")))
		require.NoError(t, err)
		require.Equal(t, enginetypes.InvalidStatus, invalid.Status)
		require.Equal(t, &canonical[len(canonical)-2].ExecutionPayload.BlockHash, invalid.LatestValidHash)

		require.Equal(t, oldestForkPoint, minUnwindable())
		require.NoError(t, node.ChainDB.View(ctx, func(tx kv.Tx) error {
			require.Equal(t, head, rawdb.ReadHeadBlockHash(tx))
			for _, p := range canonical {
				hash, err := rawdb.ReadCanonicalHash(tx, p.ExecutionPayload.BlockNumber.Uint64())
				require.NoError(t, err)
				require.Equal(t, p.ExecutionPayload.BlockHash, hash)
			}
			return nil
		}))
	})
}
