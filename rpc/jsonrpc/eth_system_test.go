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
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

func TestCapabilities(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()

	// Use a small prune distance so tests don't need to generate 100k blocks.
	const chainSize = 20
	const testPruneDistance = uint64(10)

	testLegacyFull := prune.Mode{
		Initialised: true,
		History:     prune.Distance(testPruneDistance),
		Blocks:      prune.KeepPostMergeBlocksPruneMode, // chain-specific history expiry (pre-merge blocks not kept on merge chains)
	}
	// Both History and Blocks finite — stands in for both the post-#21342
	// production FullMode shape and MinimalMode at test scale (the production
	// distances differ but the per-subtest assertions don't care which).
	testMinimalMode := prune.Mode{
		Initialised: true,
		History:     prune.Distance(testPruneDistance),
		Blocks:      prune.Distance(testPruneDistance),
	}

	setupAPI := func(t *testing.T, pruneMode prune.Mode, commitmentHistory bool, persistReceipts bool) (*APIImpl, uint64) {
		t.Helper()
		key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr := crypto.PubkeyToAddress(key.PublicKey)
		gspec := &types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

		// Generate and insert blocks so Execution stage progress is set.
		signer := types.LatestSigner(gspec.Config)
		c, err := m.GenerateChain(chainSize, func(i int, b *blockgen.BlockGen) {
			b.SetCoinbase(common.Address{1})
			tx, txErr := types.SignTx(types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"), uint256.NewInt(1), 21000, uint256.NewInt(uint64(i+1)*common.GWei), nil), *signer, key)
			if txErr != nil {
				t.Fatal(txErr)
			}
			b.AddTx(tx)
		})
		require.NoError(t, err)
		require.NoError(t, m.InsertChain(c))

		// Write prune mode and commitment history flag.
		// prune.EnsureNotChanged writes on empty keys; execmoduletester never pre-populates them.
		ctx := t.Context()
		tx, err := m.DB.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = prune.EnsureNotChanged(tx, pruneMode)
		require.NoError(t, err)
		require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(tx, commitmentHistory))
		if persistReceipts {
			require.NoError(t, kvcfg.PersistReceipts.ForceWrite(tx, true))
		}
		require.NoError(t, tx.Commit())

		roTx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer roTx.Rollback()
		head, err := stages.GetStageProgress(roTx, stages.Execution)
		require.NoError(t, err)

		return newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil), head
	}

	setupAPIWithMerge := func(t *testing.T, mergeAt uint64, persistReceipts bool) *APIImpl {
		t.Helper()
		key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr := crypto.PubkeyToAddress(key.PublicKey)
		cfgWithMerge := chain.TestChainBerlinConfig.Copy()
		cfgWithMerge.MergeHeight = &mergeAt
		gspec := &types.Genesis{
			Config: cfgWithMerge,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))
		signer := types.LatestSigner(gspec.Config)
		c, err := m.GenerateChain(chainSize, func(i int, b *blockgen.BlockGen) {
			b.SetCoinbase(common.Address{1})
			tx, txErr := types.SignTx(types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"), uint256.NewInt(1), 21000, uint256.NewInt(uint64(i+1)*common.GWei), nil), *signer, key)
			if txErr != nil {
				t.Fatal(txErr)
			}
			b.AddTx(tx)
		})
		require.NoError(t, err)
		require.NoError(t, m.InsertChain(c))
		// The prune mode alone no longer declares chain history expiry: the boundary is
		// resolved from the block data on disk, so the fixture has to have its shape.
		dropTransactions(t, m.DB, 1, mergeAt)
		ctx := t.Context()
		dbTx, err := m.DB.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer dbTx.Rollback()
		_, err = prune.EnsureNotChanged(dbTx, testLegacyFull)
		require.NoError(t, err)
		require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(dbTx, false))
		if persistReceipts {
			require.NoError(t, kvcfg.PersistReceipts.ForceWrite(dbTx, true))
		}
		require.NoError(t, dbTx.Commit())
		return newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	}

	oldest := func(t *testing.T, f CapabilityField) uint64 {
		t.Helper()
		require.NotNil(t, f.OldestBlock)
		return uint64(*f.OldestBlock)
	}
	window := func(t *testing.T, f CapabilityField) uint64 {
		t.Helper()
		require.NotNil(t, f.DeleteStrategy)
		require.Equal(t, deleteStrategyWindow, f.DeleteStrategy.Type)
		return uint64(f.DeleteStrategy.RetentionBlocks)
	}

	t.Run("archive_no_commitment", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, prune.ArchiveMode, false, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		require.Equal(t, head, uint64(result.Head.Number))
		require.NotEqual(t, common.Hash{}, result.Head.Hash)
		require.Equal(t, uint64(0), oldest(t, result.State))
		require.Equal(t, uint64(0), oldest(t, result.Tx))
		require.Equal(t, uint64(0), oldest(t, result.Logs))
		require.Equal(t, uint64(0), oldest(t, result.Receipts))
		require.Equal(t, uint64(0), oldest(t, result.Blocks))
		// archive keeps everything: no delete strategy on any field
		require.Nil(t, result.State.DeleteStrategy)
		require.Nil(t, result.Tx.DeleteStrategy)
		require.Nil(t, result.Blocks.DeleteStrategy)
		require.True(t, result.StateProofs.Disabled)
		require.Nil(t, result.StateProofs.OldestBlock)
	})

	t.Run("archive_with_commitment", func(t *testing.T) {
		t.Parallel()
		api, _ := setupAPI(t, prune.ArchiveMode, true, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		require.Equal(t, uint64(0), oldest(t, result.State))
		require.False(t, result.StateProofs.Disabled)
		require.Equal(t, uint64(0), oldest(t, result.StateProofs))
		require.Nil(t, result.StateProofs.DeleteStrategy)
	})

	t.Run("full_no_commitment", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testLegacyFull, false, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		// state/logs/receipts: finite history window
		require.Equal(t, pruned, oldest(t, result.State))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.State))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		// KeepPostMergeBlocksPruneMode: no explicit window; oldest depends on chain history expiry
		// (here 0 because the test chain has no MergeHeight)
		require.Equal(t, uint64(0), oldest(t, result.Tx))
		require.Equal(t, uint64(0), oldest(t, result.Blocks))
		require.Nil(t, result.Tx.DeleteStrategy)
		require.Nil(t, result.Blocks.DeleteStrategy)
		require.True(t, result.StateProofs.Disabled)
	})

	t.Run("full_persist_receipts", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testLegacyFull, false, true)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		// --prune.include-receipts without a window of its own: the cache is retired
		// alongside state history, so receipts and logs follow that window instead of
		// reaching genesis, and they advertise it.
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
		// state still respects history prune distance
		require.Equal(t, pruned, oldest(t, result.State))
	})

	t.Run("full_with_commitment", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testLegacyFull, true, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		require.Equal(t, head-testPruneDistance, oldest(t, result.StateProofs))
		require.False(t, result.StateProofs.Disabled)
		require.Equal(t, testPruneDistance, window(t, result.StateProofs))
	})

	for _, tc := range []struct {
		name       string
		history    prune.BlockAmount
		commitment prune.Distance
	}{
		{"archive_commitment_window", prune.ArchiveMode.History, 5},
		{"full_shorter_commitment_window", prune.Distance(testPruneDistance), 5},
		{"unstarted_commitment_window", prune.Distance(chainSize * 3), prune.Distance(chainSize * 2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mode := prune.ArchiveMode
			mode.History, mode.CommitmentHistory = tc.history, tc.commitment
			api, head := setupAPI(t, mode, true, false)
			result, err := api.Capabilities(t.Context())
			require.NoError(t, err)
			require.Equal(t, tc.history.PruneTo(head), oldest(t, result.StateProofs), "commitment files have not been retired")
			require.Equal(t, uint64(tc.commitment), window(t, result.StateProofs))
		})
	}

	t.Run("minimal_no_commitment", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testMinimalMode, false, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		// minimal prunes everything including blocks and tx
		require.Equal(t, pruned, oldest(t, result.State))
		require.Equal(t, pruned, oldest(t, result.Tx))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, pruned, oldest(t, result.Blocks))
		require.Equal(t, testPruneDistance, window(t, result.State))
		require.Equal(t, testPruneDistance, window(t, result.Tx))
		require.Equal(t, testPruneDistance, window(t, result.Blocks))
		require.True(t, result.StateProofs.Disabled)
	})

	t.Run("minimal_with_commitment", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testMinimalMode, true, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		require.Equal(t, head-testPruneDistance, oldest(t, result.StateProofs))
		require.False(t, result.StateProofs.Disabled)
		require.Equal(t, testPruneDistance, window(t, result.StateProofs))
	})

	// Post-#21342 production FullMode: Blocks is a finite Distance (EIP-8252 retention window),
	// not the KeepPostMergeBlocksPruneMode sentinel. Without --prune.include-receipts, receipts/logs are
	// bounded by max(stateOldest, blocksOldest) — equal here, so both report the prune window.
	t.Run("full_eip8252_no_persist", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testMinimalMode, false, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		require.Equal(t, pruned, oldest(t, result.State))
		require.Equal(t, pruned, oldest(t, result.Tx))
		require.Equal(t, pruned, oldest(t, result.Blocks))
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.State))
		require.Equal(t, testPruneDistance, window(t, result.Tx))
		require.Equal(t, testPruneDistance, window(t, result.Blocks))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
	})

	// full (EIP-8252) + --prune.include-receipts: it widens past state history, but
	// block bodies and log indexes are still pruned at prune.Blocks, so receipts/logs are
	// bounded by blocksOldest, NOT genesis. This is the common pruned-archive config and the
	// case a routing layer would misroute if oldestBlock were reported as 0.
	t.Run("full_eip8252_persist_receipts", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testMinimalMode, false, true)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
		require.Equal(t, pruned, oldest(t, result.State))
		require.Equal(t, pruned, oldest(t, result.Tx))
		require.Equal(t, pruned, oldest(t, result.Blocks))
	})

	// minimal + --prune.include-receipts: block bodies and log indexes are still pruned at the same
	// distance as state, so it cannot widen receipts/logs past blocksOldest —
	// eth_getBlockReceipts needs the body and getLogsV3 needs the log indexes.
	t.Run("minimal_persist_receipts", func(t *testing.T) {
		t.Parallel()
		api, head := setupAPI(t, testMinimalMode, false, true)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		pruned := head - testPruneDistance
		require.Equal(t, pruned, oldest(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, pruned, oldest(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
		require.Equal(t, pruned, oldest(t, result.State))
		require.Equal(t, pruned, oldest(t, result.Tx))
		require.Equal(t, pruned, oldest(t, result.Blocks))
		require.Equal(t, testPruneDistance, window(t, result.State))
		require.Equal(t, testPruneDistance, window(t, result.Tx))
		require.Equal(t, testPruneDistance, window(t, result.Blocks))
	})

	// full mode on a chain with MergeHeight: pre-merge tx/blocks are not kept,
	// so tx.oldestBlock and blocks.oldestBlock must reflect the merge point, not 0.
	t.Run("full_merge_height", func(t *testing.T) {
		t.Parallel()
		mergeAt := uint64(chainSize / 2) // = 10, well within the 20-block chain
		api := setupAPIWithMerge(t, mergeAt, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		// tx and blocks must start at the merge point, not 0
		require.Equal(t, mergeAt, oldest(t, result.Tx))
		require.Equal(t, mergeAt, oldest(t, result.Blocks))
		// state is still limited by history prune distance
		require.Equal(t, uint64(chainSize)-testPruneDistance, oldest(t, result.State))
	})

	// When MergeHeight > head-pruneDistance, pre-merge blocks are absent (KeepPostMergeBlocksPruneMode)
	// so receipts.oldestBlock and logs.oldestBlock must be clamped to the merge point.
	t.Run("full_merge_height_receipts_seam", func(t *testing.T) {
		t.Parallel()
		mergeAt := uint64(chainSize - 2) // 18 > head-testPruneDistance=10
		api := setupAPIWithMerge(t, mergeAt, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		// blocks constraint (mergeAt=18) is tighter than state (10): both receipts and logs must reflect it
		require.Equal(t, mergeAt, oldest(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, mergeAt, oldest(t, result.Logs))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
	})

	// full mode + --prune.include-receipts on a merge chain: pre-merge blocks were never downloaded,
	// so their receipts were never persisted. receipts/logs.oldestBlock must reflect the merge point.
	t.Run("full_persist_receipts_merge_height", func(t *testing.T) {
		t.Parallel()
		mergeAt := uint64(chainSize / 2) // = 10
		api := setupAPIWithMerge(t, mergeAt, true)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		require.Equal(t, mergeAt, oldest(t, result.Receipts))
		require.Equal(t, mergeAt, oldest(t, result.Logs))
		// The merge point and the history window bound the same block here, but only
		// the window moves with the head, so it is the one that describes the retention.
		require.Equal(t, testPruneDistance, window(t, result.Receipts))
		require.Equal(t, testPruneDistance, window(t, result.Logs))
	})

	t.Run("wire_format", func(t *testing.T) {
		t.Parallel()
		api, _ := setupAPI(t, testMinimalMode, false, false)
		result, err := api.Capabilities(t.Context())
		require.NoError(t, err)
		raw, err := json.Marshal(result)
		require.NoError(t, err)
		s := string(raw)
		require.Contains(t, s, fmt.Sprintf(`"retentionBlocks":"0x%x"`, testPruneDistance), "retentionBlocks must be hex-encoded per execution-apis uint schema")
		require.NotContains(t, s, fmt.Sprintf(`"retentionBlocks":%d`, testPruneDistance), "retentionBlocks must not be a plain decimal integer")
		require.Contains(t, s, `"oldestBlock":"0x`, "oldestBlock must be hex-encoded")
		require.Contains(t, s, `"disabled":false`, "disabled:false must be present, not omitted")
		require.Contains(t, s, `"stateproofs":{"disabled":true}`, "disabled category must serialize as {disabled:true} only")
	})

	// head_zero pins that ReadCanonicalHash(tx, 0) returns the genesis hash, not the zero hash.
	t.Run("head_zero", func(t *testing.T) {
		t.Parallel()
		key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr := crypto.PubkeyToAddress(key.PublicKey)
		gspec := &types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

		ctx := t.Context()
		dbTx, err := m.DB.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer dbTx.Rollback()
		_, err = prune.EnsureNotChanged(dbTx, prune.ArchiveMode)
		require.NoError(t, err)
		require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(dbTx, false))
		require.NoError(t, dbTx.Commit())

		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.Capabilities(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(0), uint64(result.Head.Number))
		require.NotEqual(t, common.Hash{}, result.Head.Hash)
	})
}

func TestGasPrice(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}

	cases := []struct {
		description   string
		chainSize     int
		expectedPrice *big.Int
	}{
		{
			description: "standard settings 60 blocks",
			chainSize:   60,
			// New two-phase oracle: phase1 fetches last checkBlocks=20 (blocks 41-60, prices 41-60 GWei),
			// phase2 extends by sparseCount=20 more (blocks 21-40, prices 21-40 GWei).
			// Total 40 prices [21-60], percentile 60 → index 23 → 44 GWei.
			expectedPrice: big.NewInt(common.GWei * int64(44)),
		},
		{
			description:   "standard settings 30 blocks",
			chainSize:     30,
			expectedPrice: big.NewInt(common.GWei * int64(18)),
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.description, func(t *testing.T) {
			m := createGasPriceTestKV(t, chain.TestChainBerlinConfig, testCase.chainSize)
			defer m.DB.Close()
			eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

			ctx := context.Background()
			result, err := eth.GasPrice(ctx)
			if err != nil {
				t.Fatalf("error getting gas price: %s", err)
			}

			if testCase.expectedPrice.Cmp(result.ToInt()) != 0 {
				t.Fatalf("gas price mismatch, want %d, got %d", testCase.expectedPrice, result.ToInt())
			}
		})
	}
}

func TestGasPriceAddsHeadBaseFee(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m := createGasPriceTestKV(t, chain.TestChainOsakaConfig, 30)
	defer m.DB.Close()
	eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()

	tx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head := rawdb.ReadCurrentHeader(tx)
	require.NotNil(t, head)
	require.NotNil(t, head.BaseFee)
	require.False(t, head.BaseFee.IsZero())

	tip, err := eth.MaxPriorityFeePerGas(ctx)
	require.NoError(t, err)
	price, err := eth.GasPrice(ctx)
	require.NoError(t, err)
	want := new(uint256.Int).Add((*uint256.Int)(tip), head.BaseFee)
	require.Equal(t, want, (*uint256.Int)(price))
}

// The base fee must come from the head the tip was sampled at, not from a head header
// marker that lags the forkchoice head.
func TestGasPriceBaseFeeFromTipHead(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m := createGasPriceTestKV(t, chain.TestChainOsakaConfig, 30)
	defer m.DB.Close()
	eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()

	rwTx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	latest, err := rpchelper.GetLatestBlockNumber(rwTx)
	require.NoError(t, err)
	head, err := m.BlockReader.HeaderByNumber(ctx, rwTx, latest)
	require.NoError(t, err)
	stale, err := m.BlockReader.HeaderByNumber(ctx, rwTx, latest-10)
	require.NoError(t, err)
	require.NotEqual(t, head.BaseFee, stale.BaseFee)
	require.NoError(t, rawdb.WriteHeadHeaderHash(rwTx, stale.Hash()))
	require.NoError(t, rwTx.Commit())

	tip, err := eth.MaxPriorityFeePerGas(ctx)
	require.NoError(t, err)
	price, err := eth.GasPrice(ctx)
	require.NoError(t, err)
	want := new(uint256.Int).Add((*uint256.Int)(tip), head.BaseFee)
	require.Equal(t, want, (*uint256.Int)(price))
}

// TestGasPriceCachedTipFollowsLatest checks that the cached tip is served only for the block the latest tag resolves
// to. When the consensus client's last accepted head is not on the canonical chain, that is the executed block, not
// the block at that head's number.
func TestGasPriceCachedTipFollowsLatest(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	m := createGasPriceTestKV(t, chain.TestChainOsakaConfig, 30)
	defer m.DB.Close()
	eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()

	rwTx, err := m.DB.BeginRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	latest, err := rpchelper.GetLatestBlockNumber(rwTx)
	require.NoError(t, err)
	below, err := m.BlockReader.HeaderByNumber(ctx, rwTx, latest-10)
	require.NoError(t, err)
	rawdb.WriteForkchoiceHead(rwTx, below.Hash())
	require.NoError(t, rwTx.Commit())

	eth.gasCache.SetLatest(below.Hash(), uint256.NewInt(7))
	tip, head, err := eth.cachedTipAtHead(ctx)
	require.NoError(t, err)
	require.Equal(t, uint256.NewInt(7), tip)
	require.Equal(t, below.Hash(), head.Hash())

	accepted := common.Hash{0xfc}
	eth.gasCache.SetLatest(accepted, uint256.NewInt(7))
	tip, _, err = eth.cachedTipAtHead(ctx)
	require.NoError(t, err)
	require.Nil(t, tip, "cached for another block than the head")

	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		rawdb.WriteForkchoiceHead(tx, accepted)
		return rawdb.WriteHeaderNumber(tx, accepted, latest-10)
	}))
	for _, cached := range []common.Hash{accepted, below.Hash()} {
		eth.gasCache.SetLatest(cached, uint256.NewInt(7))
		tip, _, err = eth.cachedTipAtHead(ctx)
		require.NoError(t, err)
		require.Nil(t, tip, "the head is not canonical")
	}
}

func TestEthConfigPQRegistrationContracts(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(10)
	validator, builder := common.Address{0xa1}, common.Address{0xb1}
	cfg.ValidatorPQRegistrationContract = &validator
	cfg.BuilderPQRegistrationContract = &builder

	m := execmoduletester.New(t, execmoduletester.WithChainConfig(cfg))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	beforeBogota := hexutil.Uint64(9)
	resp, err := api.Config(t.Context(), &beforeBogota)
	require.NoError(t, err)
	require.NotNil(t, resp.Next)
	for key, want := range map[string]common.Address{
		"VALIDATOR_PQ_REGISTRATION_REQUEST_PREDEPLOY_ADDRESS": validator,
		"BUILDER_PQ_REGISTRATION_REQUEST_PREDEPLOY_ADDRESS":   builder,
	} {
		require.NotContains(t, resp.Current.SystemContracts, key)
		require.Equal(t, want, resp.Next.SystemContracts[key], key)
	}
}

func TestEthConfig(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	t.Parallel()
	toTimeArg := func(t hexutil.Uint64) *hexutil.Uint64 { return &t }
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	// One chain per genesis file. A case with a head writes to its chain, so it gets its own.
	sharedChains := map[string]*execmoduletester.ExecModuleTester{}
	parent := t
	for _, test := range []struct {
		name                 string
		genesisFilePath      string
		head                 *types.Header
		blockTimeOverride    *hexutil.Uint64
		wantResponseFilePath string
		wantIsError          error
	}{
		{
			name:                 "hoodi prague scheduled but not activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_prague_scheduled_no_osaka_no_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1742999830),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_prague_scheduled_no_osaka_no_bpos_response_prague_not_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled but not activated with 5 bpos none activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753110000),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_not_activated_bpo_none_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos none activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753110150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_none_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos bpo1 activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753111150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_1_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos bpo2 activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753112150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_2_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos bpo3 activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753113150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_3_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos bpo4 activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753114150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_4_activated.json"),
		},
		{
			name:                 "hoodi osaka scheduled and activated with 5 bpos bpo5 activated",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1753115150),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "hoodi_osaka_scheduled_with_5_bpos_response_osaka_activated_bpo_5_activated.json"),
		},
		{
			name:                 "mainnet prague scheduled and activated no osaka no bpos",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1746612311 + 1000),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_response_prague_activated.json"),
		},
		{
			name:                 "mainnet prague scheduled but not activated no osaka no bpos with blockTimeOverride at shanghai",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_genesis.json"),
			blockTimeOverride:    toTimeArg(1710338135 - 1000),
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_response_head_at_shanghai.json"),
		},
		{
			name:                 "mainnet prague scheduled but not activated no osaka no bpos with head at shanghai",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_genesis.json"),
			head:                 &types.Header{Number: *uint256.NewInt(123), Time: 1710338135 - 1000},
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "mainnet_prague_scheduled_no_osaka_no_bpos_response_head_at_shanghai.json"),
		},
		{
			name:                 "steel example genesis with head at genesis block and no blockTimeOverride",
			genesisFilePath:      path.Join(".", "testdata", "eth_config", "steel_example_1_genesis.json"),
			blockTimeOverride:    nil,
			head:                 nil,
			wantResponseFilePath: path.Join(".", "testdata", "eth_config", "steel_example_1_response_head_at_genesis.json"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			m := sharedChains[test.genesisFilePath]
			if m == nil || test.head != nil {
				var genesis types.Genesis
				require.NoError(t, common.LoadJSON(test.genesisFilePath, &genesis))
				owner := parent
				if test.head != nil {
					owner = t
				}
				m = execmoduletester.New(owner, execmoduletester.WithGenesisSpec(&genesis), execmoduletester.WithKey(key))
				if test.head == nil {
					sharedChains[test.genesisFilePath] = m
				}
			}
			eth := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			if test.head != nil {
				tx, err := m.DB.BeginTemporalRw(ctx)
				require.NoError(t, err)
				defer tx.Rollback()
				rawdb.WriteForkchoiceHead(tx, test.head.Hash())
				err = rawdb.WriteHeader(tx, test.head)
				require.NoError(t, err)
				err = rawdb.WriteCanonicalHash(tx, test.head.Hash(), test.head.Number.Uint64())
				require.NoError(t, err)
				err = tx.Commit()
				require.NoError(t, err)
			}
			result, err := eth.Config(t.Context(), test.blockTimeOverride)
			require.ErrorIs(t, err, test.wantIsError)
			haveResponseBytes, err := json.MarshalIndent(result, "", "    ")
			require.NoError(t, err)
			wantResponseBytes, err := os.ReadFile(test.wantResponseFilePath)
			require.NoError(t, err)
			want, have := string(wantResponseBytes), string(haveResponseBytes)
			// replace \r\n with \n is necessary for CI on windows
			want, have = strings.ReplaceAll(want, "\r\n", "\n"), strings.ReplaceAll(have, "\r\n", "\n")
			require.Equal(t, want, have)
		})
	}
}

func TestBaseFee(t *testing.T) {
	t.Parallel()
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	addr := crypto.PubkeyToAddress(key.PublicKey)

	t.Run("pre-London returns nil", func(t *testing.T) {
		t.Parallel()
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}), execmoduletester.WithKey(key))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.BaseFee(context.Background())
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("post-London returns fee", func(t *testing.T) {
		t.Parallel()
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainOsakaConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}), execmoduletester.WithKey(key))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.BaseFee(context.Background())
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Positive(t, result.ToInt().Sign())
	})
}

func TestBlobBaseFee(t *testing.T) {
	t.Parallel()
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	addr := crypto.PubkeyToAddress(key.PublicKey)

	t.Run("pre-Cancun returns nil", func(t *testing.T) {
		t.Parallel()
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}), execmoduletester.WithKey(key))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.BlobBaseFee(context.Background())
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("post-Cancun returns fee", func(t *testing.T) {
		t.Parallel()
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainOsakaConfig,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}), execmoduletester.WithKey(key))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		result, err := api.BlobBaseFee(context.Background())
		require.NoError(t, err)
		require.NotNil(t, result)
	})

	// The next block's blob base fee uses the blob schedule at the head's timestamp, also when BPO1 starts in the next
	// slot; the head's own fee is 8_669_718 before BPO1 and 14_547 at it.
	const headTime, excessBlobGas = 1_000_000, 80_000_000
	for _, c := range []struct {
		name     string
		bpo1Time uint64
		baseFee  *uint256.Int
		want     uint64
	}{
		{"BPO1 starts in the next slot", headTime + 12, nil, 8_899_635},
		{"BPO1 starts in the next slot, below the reserve price", headTime + 12, uint256.NewInt(7), 8_014_995},
		{"BPO1 starts at the head", headTime, nil, 14_778},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			config := *chain.TestChainOsakaConfig
			config.Bpo1Time = common.NewUint64(c.bpo1Time)
			config.BlobSchedule = map[string]*params.BlobConfig{"bpo1": {Target: 10, Max: 15, BaseFeeUpdateFraction: 8346193}}
			excess, blobGasUsed := uint64(excessBlobGas), uint64(3*params.GasPerBlob)
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
				Config: &config, Timestamp: headTime, BaseFee: c.baseFee, ExcessBlobGas: &excess, BlobGasUsed: &blobGasUsed,
				Alloc: types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
			}), execmoduletester.WithKey(key))
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			result, err := api.BlobBaseFee(context.Background())
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, c.want, result.ToInt().Uint64())

			history, err := api.FeeHistory(context.Background(), 1, rpc.LatestBlockNumber, nil)
			require.NoError(t, err)
			require.Equal(t, c.want, history.BlobBaseFee[len(history.BlobBaseFee)-1].ToInt().Uint64())
		})
	}
}

func createGasPriceTestKV(t testing.TB, config *chain.Config, chainSize int) *execmoduletester.ExecModuleTester {
	var (
		key, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
		addr   = crypto.PubkeyToAddress(key.PublicKey)
		gspec  = &types.Genesis{
			Config: config,
			Alloc:  types.GenesisAlloc{addr: {Balance: big.NewInt(math.MaxInt64)}},
		}
		signer = types.LatestSigner(gspec.Config)
	)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(gspec), execmoduletester.WithKey(key))

	// Generate testing blocks
	chain, err := m.GenerateChain(chainSize, func(i int, b *blockgen.BlockGen) {
		b.SetCoinbase(common.Address{1})
		tx, txErr := types.SignTx(types.NewTransaction(b.TxNonce(addr), common.HexToAddress("deadbeef"), uint256.NewInt(100), 21000, uint256.NewInt(uint64(int64(i+1)*common.GWei)), nil), *signer, key)
		if txErr != nil {
			t.Fatalf("failed to create tx: %v", txErr)
		}
		b.AddTx(tx)
	})
	if err != nil {
		t.Error(err)
	}
	// Construct testing chain
	if err = m.InsertChain(chain); err != nil {
		t.Error(err)
	}

	return m
}

// feeHistoryResult writes quantities as 0x-prefixed hex without leading zeros.
func TestFeeHistoryResultJSON(t *testing.T) {
	res := feeHistoryResult{
		OldestBlock:  hexutil.Uint64(16),
		Reward:       [][]hexutil.U256{{hexutil.U256(*uint256.NewInt(0)), hexutil.U256(*uint256.NewInt(1_000_000_000))}},
		BaseFee:      []hexutil.U256{hexutil.U256(*uint256.NewInt(1)), hexutil.U256(*new(uint256.Int).Lsh(uint256.NewInt(1), 255))},
		GasUsedRatio: []float64{0.5},
	}
	got, err := json.Marshal(res)
	require.NoError(t, err)
	require.JSONEq(t, `{"oldestBlock":"0x10","reward":[["0x0","0x3b9aca00"]],"baseFeePerGas":["0x1","0x8000000000000000000000000000000000000000000000000000000000000000"],"gasUsedRatio":[0.5]}`, string(got))
}

// A fee history with no blocks still holds the baseFeePerGas and gasUsedRatio
// arrays that the spec requires.
func TestFeeHistoryEmpty(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainOsakaConfig,
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	result, err := api.FeeHistory(context.Background(), 0, rpc.LatestBlockNumber, nil)
	require.NoError(t, err)
	got, err := jsonstream.Marshal(result)
	require.NoError(t, err)
	require.JSONEq(t, `{"oldestBlock":"0x0","baseFeePerGas":[],"gasUsedRatio":[]}`, string(got))
}

func TestFeeHistoryRemoteHeaderRange(t *testing.T) {
	m := newLogsTestModule(t)
	chain, err := m.GenerateChain(3, logTopicAt(t, 1, common.Hash{1}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain))
	db, _ := remoteHistoryDB(t, m.DB)
	base := NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, nil)
	hash := chain.Blocks[1].Hash()
	perBlock := fmt.Errorf("unexpected per-block header read")
	reader := base._blockReader
	for i, block := range chain.Blocks {
		base._blockReader = failHeaderReadBlockReader{FullBlockReader: base._blockReader, blockNumber: uint64(i + 1), hash: block.Hash(), err: perBlock}
	}
	local := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	want, err := local.FeeHistory(t.Context(), 3, 3, nil)
	require.NoError(t, err)
	require.Len(t, want.GasUsedRatio, 3)
	api := newEthApiForTest(base, db, nil, nil)
	got, err := api.FeeHistory(t.Context(), 3, 3, nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	again, err := api.FeeHistory(t.Context(), 1, 2, nil)
	require.NoError(t, err)
	require.Equal(t, want.GasUsedRatio[1:2], again.GasUsedRatio)
	writeSibling := func(extra byte) common.Hash {
		t.Helper()
		h := chain.Blocks[0].Header()
		h.Extra = []byte{extra}
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
			return rawdb.WriteHeader(tx, h)
		}))
		return h.Hash()
	}
	writeSibling(1)
	got, err = newEthApiForTest(base, db, nil, nil).FeeHistory(t.Context(), 3, 3, nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	extra := []common.Hash{writeSibling(2), writeSibling(3), writeSibling(4)}
	_, err = newEthApiForTest(base, db, nil, nil).FeeHistory(t.Context(), 3, 3, nil)
	require.ErrorIs(t, err, perBlock)
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, h := range extra {
			rawdb.DeleteHeader(tx, h, 1)
		}
		return nil
	}))

	base._blockReader = reader
	for _, body := range [][]byte{{0xff}, nil} {
		require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
			if body == nil {
				rawdb.DeleteBody(tx, hash, 2)
				return nil
			}
			return tx.Put(kv.BlockBody, dbutils.BlockBodyKey(2, hash), body)
		}))
		got, err = newEthApiForTest(base, db, nil, nil).FeeHistory(t.Context(), 3, 3, nil)
		require.NoError(t, err)
		require.Equal(t, want.GasUsedRatio[:1], got.GasUsedRatio)
	}
}

func TestFeeHistoryHugeBlockCount(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.TestChainOsakaConfig,
	}))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	for _, count := range []rpc.DecimalOrHex{1, 1 << 63, math.MaxUint64} {
		result, err := api.FeeHistory(context.Background(), count, rpc.LatestBlockNumber, nil)
		require.NoError(t, err)
		require.Len(t, result.GasUsedRatio, 1, "blockCount %d", uint64(count))
	}
}

func TestFeeHistoryResultFastJSONMatchesEncodingJSON(t *testing.T) {
	u := func(v uint64) hexutil.U256 { return hexutil.U256(*uint256.NewInt(v)) }
	maxU256 := hexutil.U256(*new(uint256.Int).SetAllOne())
	cases := map[string]*feeHistoryResult{
		"rewards and blobs": {
			OldestBlock:      hexutil.Uint64(25_981_495),
			Reward:           [][]hexutil.U256{{u(0), u(0xb), maxU256}, {}, nil},
			BaseFee:          []hexutil.U256{u(1), u(83_553_224), maxU256, u(0)},
			GasUsedRatio:     []float64{0, 0.5, 0.9996815666666666, 1e-7, 2.5e-10, 1e21, 123456789.125, math.Copysign(0, -1)},
			BlobBaseFee:      []hexutil.U256{u(1), u(0x71301e)},
			BlobGasUsedRatio: []float64{0.2857142857142857, 1},
		},
		"headers only":   {OldestBlock: hexutil.Uint64(16), BaseFee: []hexutil.U256{u(7)}, GasUsedRatio: []float64{0.25}, BlobGasUsedRatio: []float64{}},
		"no blocks":      {OldestBlock: hexutil.Uint64(0)},
		"empty slices":   {OldestBlock: hexutil.Uint64(1), Reward: [][]hexutil.U256{}, BaseFee: []hexutil.U256{}, GasUsedRatio: []float64{}},
		"zero oldest":    {GasUsedRatio: []float64{1}},
		"negative float": {OldestBlock: hexutil.Uint64(1), GasUsedRatio: []float64{-0.75, -3e-9}},
		"nil result":     nil,
	}
	for name, res := range cases {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(res)
			require.NoError(t, err)
			got, err := jsonstream.Marshal(res)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})
	}
	for _, bad := range []float64{math.NaN(), math.Inf(1)} {
		_, wantErr := json.Marshal(&feeHistoryResult{GasUsedRatio: []float64{bad}})
		_, gotErr := jsonstream.Marshal(&feeHistoryResult{GasUsedRatio: []float64{bad}})
		require.Error(t, wantErr)
		require.EqualError(t, gotErr, wantErr.Error())
	}
}

type syncingBackendStub struct {
	rpchelper.ApiBackend
	reply *remoteproto.SyncingReply
}

func (s syncingBackendStub) Syncing(context.Context) (*remoteproto.SyncingReply, error) {
	return s.reply, nil
}

// The RPC layer forwards the node's pin instead of computing one of its own.
func TestSyncingReportsTheStartingBlockOfTheSession(t *testing.T) {
	api := &APIImpl{ethBackend: syncingBackendStub{reply: &remoteproto.SyncingReply{
		Syncing:          true,
		StartingBlock:    proto.Uint64(100),
		CurrentBlock:     150,
		LastNewBlockSeen: 500,
	}}}

	result, err := api.Syncing(t.Context())
	require.NoError(t, err)
	status, ok := result.(map[string]any)
	require.True(t, ok)
	require.Equal(t, hexutil.Uint64(100), status["startingBlock"])
	require.Equal(t, hexutil.Uint64(150), status["currentBlock"])
	require.Equal(t, hexutil.Uint64(500), status["highestBlock"])
}

// A node predating the field sends no pin, and the version check lets it: the
// reply must then date the session to the current block, not to genesis.
func TestSyncingWithoutAPinReportsTheCurrentBlock(t *testing.T) {
	api := &APIImpl{ethBackend: syncingBackendStub{reply: &remoteproto.SyncingReply{
		Syncing:          true,
		CurrentBlock:     150,
		LastNewBlockSeen: 500,
	}}}

	result, err := api.Syncing(t.Context())
	require.NoError(t, err)
	status, ok := result.(map[string]any)
	require.True(t, ok)
	require.Equal(t, hexutil.Uint64(150), status["startingBlock"])
}
