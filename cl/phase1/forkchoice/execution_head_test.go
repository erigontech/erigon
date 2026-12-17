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

package forkchoice

import (
	"errors"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type executionHeadGraph struct {
	*getFinalizedExecutionHashForkGraph
	verified bool
}

func (g *executionHeadGraph) PayloadAccepted(common.Hash) (bool, bool) { return g.verified, true }

func executionHeadFixture(t *testing.T) (*ForkChoiceStore, *executionHeadGraph, ForkChoiceNode) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
	cfg.GloasForkEpoch = 0
	cfg.InitializeForkSchedule()
	head := ForkChoiceNode{Root: common.Hash{1}, PayloadStatus: cltypes.PayloadStatusFull}
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{2}
	block.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{3}
	graph := &executionHeadGraph{
		getFinalizedExecutionHashForkGraph: &getFinalizedExecutionHashForkGraph{blocks: map[common.Hash]*cltypes.SignedBeaconBlock{head.Root: block}},
		verified:                           true,
	}
	store := &ForkChoiceStore{beaconCfg: &cfg, forkGraph: graph}
	return store, graph, head
}

func TestGetExecutionHeadResolvesNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*ForkChoiceStore, *executionHeadGraph, *ForkChoiceNode)
		want   common.Hash
		ready  bool
	}{
		{
			name:  "Gloas FULL verified",
			want:  common.Hash{3},
			ready: true,
		},
		{
			name: "Gloas FULL unverified",
			mutate: func(_ *ForkChoiceStore, graph *executionHeadGraph, _ *ForkChoiceNode) {
				graph.verified = false
			},
			want:  common.Hash{3},
			ready: true,
		},
		{
			name: "Gloas EMPTY",
			mutate: func(_ *ForkChoiceStore, _ *executionHeadGraph, head *ForkChoiceNode) {
				head.PayloadStatus = cltypes.PayloadStatusEmpty
			},
			want:  common.Hash{2},
			ready: true,
		},
		{
			name: "Gloas PENDING",
			mutate: func(_ *ForkChoiceStore, _ *executionHeadGraph, head *ForkChoiceNode) {
				head.PayloadStatus = cltypes.PayloadStatusPending
			},
			want:  common.Hash{2},
			ready: true,
		},
		{
			name: "pre-Gloas block",
			mutate: func(store *ForkChoiceStore, graph *executionHeadGraph, head *ForkChoiceNode) {
				graph.blocks[head.Root] = cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.FuluVersion)
			},
		},
		{
			name: "block not in graph",
			mutate: func(_ *ForkChoiceStore, graph *executionHeadGraph, head *ForkChoiceNode) {
				delete(graph.blocks, head.Root)
			},
		},
		{
			name: "Gloas block without bid",
			mutate: func(store *ForkChoiceStore, graph *executionHeadGraph, head *ForkChoiceNode) {
				block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
				block.Block.Body.SignedExecutionPayloadBid = nil
				graph.blocks[head.Root] = block
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, graph, head := executionHeadFixture(t)
			if tc.mutate != nil {
				tc.mutate(store, graph, &head)
			}
			hash, ready := store.GetExecutionHead(head)
			require.Equal(t, tc.ready, ready)
			require.Equal(t, tc.want, hash)
		})
	}
}

func TestGetHeadExecutionHashFallsBackToEth1Hash(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*ForkChoiceStore, *executionHeadGraph, *ForkChoiceNode)
		want   common.Hash
	}{
		{name: "Gloas FULL", want: common.Hash{3}},
		{
			name: "Gloas EMPTY",
			mutate: func(_ *ForkChoiceStore, _ *executionHeadGraph, head *ForkChoiceNode) {
				head.PayloadStatus = cltypes.PayloadStatusEmpty
			},
			want: common.Hash{2},
		},
		{
			name: "Gloas PENDING",
			mutate: func(_ *ForkChoiceStore, _ *executionHeadGraph, head *ForkChoiceNode) {
				head.PayloadStatus = cltypes.PayloadStatusPending
			},
			want: common.Hash{2},
		},
		{
			name: "pre-Gloas block",
			mutate: func(store *ForkChoiceStore, graph *executionHeadGraph, head *ForkChoiceNode) {
				graph.blocks[head.Root] = cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.FuluVersion)
			},
			want: common.Hash{9},
		},
		{
			name: "block without bid",
			mutate: func(_ *ForkChoiceStore, graph *executionHeadGraph, head *ForkChoiceNode) {
				delete(graph.blocks, head.Root)
			},
			want: common.Hash{9},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, graph, head := executionHeadFixture(t)
			var err error
			store.eth2Roots, err = lru.New[common.Hash, common.Hash](4)
			require.NoError(t, err)
			store.eth2Roots.Add(head.Root, common.Hash{9})
			if tc.mutate != nil {
				tc.mutate(store, graph, &head)
			}
			require.Equal(t, tc.want, store.GetHeadExecutionHash(head))
		})
	}
}

func TestRecordExecutionHead(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want common.Hash
	}{
		{name: "success", want: common.Hash{2}},
		{name: "timeout", err: execution_client.ErrForkChoiceUpdateTimeout, want: common.Hash{2}},
		{name: "busy", err: execution_client.ErrForkChoiceUpdateBusy, want: common.Hash{1}},
		{name: "syncing", err: execution_client.ErrForkChoiceUpdateSyncing, want: common.Hash{1}},
		{name: "other error", err: errors.New("rejected"), want: common.Hash{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &ForkChoiceStore{}
			store.RecordExecutionHead(common.Hash{1}, nil)
			store.RecordExecutionHead(common.Hash{2}, tc.err)
			require.Equal(t, tc.want, store.LastExecutionHead())
		})
	}
}

func TestEmbeddedGloasHeadRejectionInvalidatesBothChildrenOfFailedBlock(t *testing.T) {
	t.Run("direct", func(t *testing.T) { testGloasHeadRejection(t, false) })
	t.Run("Engine API", func(t *testing.T) { testGloasHeadRejection(t, true) })
}

func testGloasHeadRejection(t *testing.T, viaEngineAPI bool) {
	t.Helper()
	ctx := t.Context()
	module := execmoduletester.New(t, execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	blocks, err := module.GenerateChain(3, nil)
	require.NoError(t, err)
	parent := blocks.Blocks[0]
	require.NoError(t, module.InsertValidateAndUfc1By1(ctx, []*types.Block{parent}))

	header := blocks.Blocks[1].Header()
	header.ReceiptHash = common.Hash{0xff}
	rejected := blocks.Blocks[1].WithSeal(header)
	header = blocks.Blocks[2].Header()
	header.ParentHash = rejected.Hash()
	head := blocks.Blocks[2].WithSeal(header)
	header.Extra = []byte("sibling")
	sibling := head.WithSeal(header)

	reader := chainreader.NewChainReaderEth1(module.ChainConfig, module.ExecModule, 0)
	require.NoError(t, reader.InsertBlocks(ctx, []*types.Block{rejected, head}))
	var client execution_client.ExecutionEngine
	if viaEngineAPI {
		downloader := engine_block_downloader.NewEngineBlockDownloader(ctx, module.Log, module.ExecModule, nil, nil, module.ChainConfig, ethconfig.Sync{}, nil)
		server := engineapi.NewEngineServer(module.Log, module.ChainConfig, module.ExecModule, downloader, false, false, false, true, nil, nil, 0, 0)
		client, err = execution_client.NewExecutionClientEngineLocal(server, reader, nil, &clparams.MainnetBeaconConfig)
	} else {
		client, err = execution_client.NewExecutionClientDirect(reader, nil)
	}
	require.NoError(t, err)
	store := newGloasPayloadTestStore(t)
	graph := newOptimisticTestGraph(store)
	for i, block := range []*types.Block{parent, rejected, head, sibling} {
		root := common.Hash{byte(i + 1)}
		payload := &cltypes.Eth1Block{BlockHash: block.Hash(), ParentHash: block.ParentHash(), SlotNumber: block.NumberU64()}
		graph.addBlock(root, payload)
		store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)
	}
	require.False(t, store.ApplyGloasHeadVerdict(parent.Hash(), true, nil))

	_, valid, err := client.ForkChoiceUpdate(ctx, common.Hash{}, common.Hash{}, head.Hash(), nil, clparams.GloasVersion)
	require.False(t, valid)
	var verdict *execution_client.InvalidPayloadError
	require.ErrorAs(t, err, &verdict)
	require.Equal(t, parent.Hash(), verdict.LatestValidHash)
	require.True(t, store.ApplyGloasHeadVerdict(head.Hash(), valid, err))
	for _, block := range []*types.Block{rejected, head, sibling} {
		status, found := store.GetRecentExecutionPayloadStatus(block.Hash())
		require.True(t, found)
		require.EqualValues(t, execution_client.PayloadStatusInvalidated, status, "block %s", block.Hash())
	}
	status, found := store.GetRecentExecutionPayloadStatus(parent.Hash())
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
}
