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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
)

type embeddedPtcVoteForkGraph struct {
	*getFinalizedExecutionHashForkGraph
	postState *state.CachingBeaconState
	envelopes map[common.Hash]bool
	invalid   map[common.Hash]bool
}

func (g *embeddedPtcVoteForkGraph) MarkHeaderAsInvalid(root common.Hash) {
	if g.invalid == nil {
		g.invalid = map[common.Hash]bool{}
	}
	g.invalid[root] = true
}

func (g *embeddedPtcVoteForkGraph) IsBlockInvalid(root common.Hash) bool {
	return g.invalid[root]
}

func TestHasImportedDescendantAfterCountsDescendantsOnly(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)

	require.True(t, store.HasImportedDescendantAfter(anchorRoot, child.Block.Slot-1))
	require.False(t, store.HasImportedDescendantAfter(anchorRoot, child.Block.Slot))
	// The anchor precedes the child: an ancestor or another branch never counts.
	require.False(t, store.HasImportedDescendantAfter(childRoot, 0))

	// A deeper descendant counts too.
	grandchild := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	grandchild.Block.Slot = 40
	grandchild.Block.ParentRoot = childRoot
	grandchildRoot, err := grandchild.Block.HashSSZ()
	require.NoError(t, err)
	graph := store.forkGraph.(*embeddedPtcVoteForkGraph)
	graph.blocks[grandchildRoot] = grandchild
	graph.headers[grandchildRoot] = &cltypes.BeaconBlockHeader{Slot: grandchild.Block.Slot, ParentRoot: childRoot}
	store.updateChildren(child.Block.Slot, childRoot, grandchildRoot)
	require.True(t, store.HasImportedDescendantAfter(anchorRoot, grandchild.Block.Slot-1))
}

func TestHasImportedDescendantAfterInvalidatedGloasPayload(t *testing.T) {
	parentHash := common.Hash{0xe1}
	for _, tc := range []struct {
		name      string
		buildsOn  common.Hash
		reachable bool
	}{
		{"FULL", parentHash, false},
		{"EMPTY", common.Hash{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, root, child := prepareEmbeddedPtcVoteBlock(t, 0, nil, nil, false, nil)
			parent, ok := store.forkGraph.GetBlock(root)
			require.True(t, ok)
			parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = parentHash
			child.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = tc.buildsOn
			require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
			require.True(t, store.HasImportedDescendantAfter(root, 0))

			store.RecordGloasPayloadResult(root, &cltypes.Eth1Block{BlockHash: parentHash}, execution_client.PayloadStatusInvalidated, nil)
			require.False(t, store.IsBlockInvalid(root))
			require.Equal(t, tc.reachable, store.HasImportedDescendantAfter(root, 0))
			store.verifiedExecutionPayloadHashes.Remove(root)
			store.eth2Roots.Remove(root)
			store.executionPayloadStatus.Remove(parentHash)
			require.Equal(t, tc.reachable, store.HasImportedDescendantAfter(root, 0))
		})
	}
}

// A pre-Gloas block has no EMPTY alternative: an invalid one cuts off itself and every child,
// whatever the child's bid claims.
func TestCutOffByInvalidationAtThePreGloasBoundary(t *testing.T) {
	store, _, _ := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	graph := store.forkGraph.(*embeddedPtcVoteForkGraph)
	add := func(block *cltypes.SignedBeaconBlock) common.Hash {
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		graph.blocks[root] = block
		return root
	}
	parent := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.FuluVersion)
	parent.Block.Slot = 30
	parentRoot := add(parent)
	child := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	child.Block.Slot = 31
	child.Block.ParentRoot = parentRoot
	childRoot := add(child)
	require.Equal(t, cltypes.PayloadStatusEmpty, store.getParentPayloadStatus(child.Block))

	require.False(t, store.cutOffByInvalidation(parentRoot))
	require.False(t, store.cutOffByInvalidation(childRoot))

	graph.MarkHeaderAsInvalid(parentRoot)
	require.True(t, store.cutOffByInvalidation(parentRoot))
	require.True(t, store.cutOffByInvalidation(childRoot))
}

func TestGloasAnchorStartsWithoutPtcVotes(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, nil, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	for _, votes := range []*sync.Map{&store.payloadTimelinessVote, &store.payloadDataAvailabilityVote} {
		value, ok := votes.Load(common.Hash(root))
		require.True(t, ok)
		require.Equal(t, [clparams.PtcSize]int8{}, value)
	}
}

func TestNewForkChoiceStoreAnchorCheckpointEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name       string
		slot       uint64
		headerSlot uint64
		wantEpoch  uint64
	}{
		{name: "advanced to epoch start", slot: 96, headerSlot: 95, wantEpoch: 3},
		{name: "block post-state", slot: 95, headerSlot: 95, wantEpoch: 3},
		{name: "advanced mid-epoch", slot: 95, headerSlot: 94, wantEpoch: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anchor := state.New(&cfg)
			require.NoError(t, anchor.SetSlot(tc.slot))
			anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: tc.headerSlot})
			anchorRoot, err := anchor.BlockRoot()
			require.NoError(t, err)

			store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, nil, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
			require.NoError(t, err)

			want := solid.Checkpoint{Epoch: tc.wantEpoch, Root: anchorRoot}
			require.Equal(t, want, store.FinalizedCheckpoint())
			require.Equal(t, want, store.JustifiedCheckpoint())
			require.Equal(t, tc.wantEpoch*cfg.SlotsPerEpoch, store.FinalizedSlot())
		})
	}
}

func TestAnchorFinalityCheckpoints(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	anchor := state.New(&cfg)
	finalized, justified, previous := solid.Checkpoint{Epoch: 1, Root: common.Hash{1}}, solid.Checkpoint{Epoch: 3, Root: common.Hash{3}}, solid.Checkpoint{Epoch: 2, Root: common.Hash{2}}
	anchor.SetFinalizedCheckpoint(finalized)
	anchor.SetCurrentJustifiedCheckpoint(justified)
	anchor.SetPreviousJustifiedCheckpoint(previous)
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, graph, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)

	gotFinalized, gotJustified, gotPrevious, ok := store.GetFinalityCheckpoints(root)
	require.True(t, ok)
	require.Equal(t, []solid.Checkpoint{finalized, justified, previous}, []solid.Checkpoint{gotFinalized, gotJustified, gotPrevious})

	_, _, _, ok = store.GetFinalityCheckpoints(common.Hash{9})
	require.False(t, ok)
}

func (g *embeddedPtcVoteForkGraph) AddChainSegment(block *cltypes.SignedBeaconBlock, _ bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	root, err := block.Block.HashSSZ()
	if err != nil {
		return nil, fork_graph.InvalidBlock, err
	}
	g.blocks[root] = block
	g.headers[root] = &cltypes.BeaconBlockHeader{Slot: block.Block.Slot, ParentRoot: block.Block.ParentRoot}
	g.addChainSegmentCalled = true
	return g.postState, fork_graph.Success, nil
}

func (g *embeddedPtcVoteForkGraph) HasEnvelope(root common.Hash) bool {
	return g.envelopes[root]
}

func TestGloasBlockEventUsesParentPayloadOptimism(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       execution_client.PayloadStatus
		optimistic   bool
		builderIndex uint64
	}{
		{"pending", execution_client.PayloadStatusNotValidated, true, 7},
		{"validated", execution_client.PayloadStatusValidated, false, 7},
		// Index 0 is the first registered builder and must still be emitted
		{"builder index 0", execution_client.PayloadStatusValidated, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, parentRoot, child := prepareEmbeddedPtcVoteBlock(t, 0, nil, nil, false, nil)
			parentHash := common.Hash{0xe1}
			parent, ok := store.forkGraph.GetBlock(parentRoot)
			require.True(t, ok)
			parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = parentHash
			child.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = parentHash
			child.Block.Body.SignedExecutionPayloadBid.Message.BuilderIndex = tc.builderIndex
			child.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = common.Hash{0xb1}
			status, recorded := store.RecordGloasPayloadResult(parentRoot, &cltypes.Eth1Block{BlockHash: parentHash}, tc.status, nil)
			require.True(t, recorded)
			require.Equal(t, tc.status, status)

			events := make(chan *beaconevents.EventStream, 8)
			sub := store.emitters.State().Subscribe(events)
			defer sub.Unsubscribe()
			require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
			childRoot, err := child.Block.HashSSZ()
			require.NoError(t, err)
			for len(events) > 0 {
				if event := <-events; event.Event == beaconevents.StateBlock {
					encoded, err := json.Marshal(event.Data)
					require.NoError(t, err)
					require.JSONEq(t, fmt.Sprintf(`{"slot":"%d","block":%q,"execution_optimistic":%t,"builder_index":"%d","block_hash":%q}`,
						child.Block.Slot, common.Hash(childRoot).Hex(), tc.optimistic, tc.builderIndex, common.Hash{0xb1}.Hex()), string(encoded))
					return
				}
			}
			t.Fatal("missing block event")
		})
	}
}

func TestOnBlockFromForwardSyncExpandsEmbeddedPtcVotesForDuplicateValidator(t *testing.T) {
	committee := make([]uint64, clparams.MaxPtcSize)
	for i := range committee {
		committee[i] = uint64(i + 1)
	}
	committee[clparams.MaxPtcSize/2] = committee[0]
	selectedPositions := make([]int, clparams.MaxPtcSize/2)
	for i := range selectedPositions {
		selectedPositions[i] = i
	}

	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, committee, selectedPositions, true, nil)
	require.True(t, store.payloadTimeliness(anchorRoot, false))
	require.True(t, store.payloadDataAvailability(anchorRoot, false))
	require.False(t, store.ShouldBuildOnFull(ForkChoiceNode{Root: anchorRoot, PayloadStatus: cltypes.PayloadStatusFull}, 2))
	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
}

func TestOnBlockFromForwardSyncAppliesEmbeddedPtcVotesForUniqueValidators(t *testing.T) {
	committee := make([]uint64, clparams.MaxPtcSize)
	for i := range committee {
		committee[i] = uint64(i + 1)
	}
	selectedPositions := make([]int, clparams.MaxPtcSize/2+1)
	for i := range selectedPositions {
		selectedPositions[i] = i
	}

	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, committee, selectedPositions, true, nil)
	require.True(t, store.payloadTimeliness(anchorRoot, false))
	require.True(t, store.payloadDataAvailability(anchorRoot, false))
	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
}

func TestOnBlockFromForwardSyncUsesMaxPtcSizeForZeroConfig(t *testing.T) {
	committee := make([]uint64, clparams.MaxPtcSize)
	for i := range committee {
		committee[i] = uint64(i + 1)
	}

	store, anchorRoot, _ := runEmbeddedPtcVoteBlock(t, 0, committee, []int{int(clparams.MaxPtcSize - 1)}, true, nil)
	votes, _, present, _ := store.PayloadAttestationVotes(anchorRoot)
	require.True(t, present)
	require.Equal(t, int8(-1), votes[clparams.MaxPtcSize-1])
	require.Zero(t, votes[clparams.MaxPtcSize-2])
}

func TestOnBlockFromForwardSyncAcceptsPersistedParentEnvelopeWithoutEngineStatus(t *testing.T) {
	store, anchorRoot, _ := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)

	require.True(t, store.HasEnvelope(anchorRoot))
}

func TestKnownForwardSyncBlockRequiresValidatedParentForLiveIngress(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)

	require.ErrorIs(t, store.ValidateBlockForPublishing(child, false), ErrParentEnvelopePending)
	require.ErrorIs(t, store.OnBlock(t.Context(), child, true, true, false), ErrParentEnvelopePending)

	store.payloadStatusByRoot.Add(anchorRoot, execution_client.PayloadStatusValidated)
	require.NoError(t, store.ValidateBlockForPublishing(child, false))
	require.NoError(t, store.OnBlock(t.Context(), child, true, true, false))
}

func dropJustifiedCheckpointState(store *ForkChoiceStore, anchorRoot common.Hash) {
	delete(store.forkGraph.(*embeddedPtcVoteForkGraph).states, anchorRoot)
	store.checkpointStates.Delete(store.JustifiedCheckpoint())
	store.mu.Lock()
	store.invalidateCachedHead()
	store.mu.Unlock()
}

func TestGloasHeadFailsWithoutJustifiedCheckpointState(t *testing.T) {
	store, anchorRoot, _ := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	dropJustifiedCheckpointState(store, anchorRoot)

	_, _, err := store.GetHeadNode()
	require.ErrorContains(t, err, "baseState not found")
}

func TestGloasCurrentSlotBlockFailsWithoutJustifiedCheckpointState(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	dropJustifiedCheckpointState(store, anchorRoot)

	sibling := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	sibling.Block.Slot = child.Block.Slot
	sibling.Block.ParentRoot = anchorRoot
	sibling.Block.ProposerIndex = child.Block.ProposerIndex + 1
	require.Equal(t, store.Slot(), sibling.Block.Slot)

	err := store.OnBlock(context.Background(), sibling, false, false, false)
	require.ErrorContains(t, err, "baseState not found")
}

func TestGloasCurrentSlotBlockUsesAnchorWhenJustifiedRootIsUnknown(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: store.JustifiedCheckpoint().Epoch, Root: common.Hash{0xee}})

	sibling := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	sibling.Block.Slot = child.Block.Slot
	sibling.Block.ParentRoot = anchorRoot
	sibling.Block.ProposerIndex = child.Block.ProposerIndex + 1
	require.NoError(t, store.OnBlock(context.Background(), sibling, false, false, false))
}

type pruningStateForkGraph struct {
	*embeddedPtcVoteForkGraph
}

func (g *pruningStateForkGraph) ReplayState(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	delete(g.headers, blockRoot)
	delete(g.states, blockRoot)
	return nil, nil
}

func TestGloasHeadUsesAnchorWhenJustifiedRootIsPrunedDuringLookup(t *testing.T) {
	store, anchorRoot, _ := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	store.forkGraph = &pruningStateForkGraph{store.forkGraph.(*embeddedPtcVoteForkGraph)}
	store.checkpointStates.Delete(store.JustifiedCheckpoint())
	store.mu.Lock()
	store.invalidateCachedHead()
	store.mu.Unlock()

	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, anchorRoot, head.Root)
	require.False(t, store.IsHeadOptimistic())
}

func TestOnBlockEmbeddedPtcVoteOverridesConflictingGossipVote(t *testing.T) {
	committee := make([]uint64, clparams.MaxPtcSize)
	for i := range committee {
		committee[i] = uint64(i + 1_000)
	}
	committee[gossipTestPTCPosition] = gossipTestValidator

	t.Run("gossip before block", func(t *testing.T) {
		store, anchorRoot, _ := runEmbeddedPtcVoteBlock(
			t,
			clparams.MaxPtcSize,
			committee,
			[]int{gossipTestPTCPosition},
			true,
			func(store *ForkChoiceStore, root common.Hash) {
				sign := addGossipPayloadAttestationSigner(t, store, root, 1, gossipTestValidator, gossipTestPTCPosition, true)
				require.NoError(t, store.OnGossipPayloadAttestationMessage(t.Context(), sign(true), nil))
				timeliness, dataAvailability, timelinessPresent, dataAvailabilityPresent := store.PayloadAttestationVotes(root)
				require.True(t, timelinessPresent)
				require.True(t, dataAvailabilityPresent)
				require.Equal(t, int8(1), timeliness[gossipTestPTCPosition])
				require.Equal(t, int8(1), dataAvailability[gossipTestPTCPosition])
			},
		)

		timeliness, dataAvailability, timelinessPresent, dataAvailabilityPresent := store.PayloadAttestationVotes(anchorRoot)
		require.True(t, timelinessPresent)
		require.True(t, dataAvailabilityPresent)
		require.Equal(t, int8(-1), timeliness[gossipTestPTCPosition])
		require.Equal(t, int8(-1), dataAvailability[gossipTestPTCPosition])
	})

	t.Run("gossip after block", func(t *testing.T) {
		store, anchorRoot, _ := runEmbeddedPtcVoteBlock(
			t,
			clparams.MaxPtcSize,
			committee,
			[]int{gossipTestPTCPosition},
			true,
			nil,
		)
		sign := addGossipPayloadAttestationSigner(t, store, anchorRoot, 1, gossipTestValidator, gossipTestPTCPosition, true)

		err := store.OnGossipPayloadAttestationMessage(t.Context(), sign(true), nil)

		require.ErrorIs(t, err, ErrPayloadAttestationNotCurrentSlot)
		timeliness, dataAvailability, timelinessPresent, dataAvailabilityPresent := store.PayloadAttestationVotes(anchorRoot)
		require.True(t, timelinessPresent)
		require.True(t, dataAvailabilityPresent)
		require.Equal(t, int8(-1), timeliness[gossipTestPTCPosition])
		require.Equal(t, int8(-1), dataAvailability[gossipTestPTCPosition])
	})
}

func runEmbeddedPtcVoteBlock(
	t *testing.T,
	configuredPtcSize uint64,
	committee []uint64,
	selectedPositions []int,
	payloadValidated bool,
	beforeBlock func(*ForkChoiceStore, common.Hash),
) (*ForkChoiceStore, common.Hash, *cltypes.SignedBeaconBlock) {
	t.Helper()
	store, anchorRoot, child := prepareEmbeddedPtcVoteBlock(t, configuredPtcSize, committee, selectedPositions, payloadValidated, beforeBlock)
	require.NoError(t, store.OnBlock(context.Background(), child, false, false, false))
	return store, anchorRoot, child
}

func gloasTestConfig() clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	cfg.InitializeForkSchedule()
	return cfg
}

func newGloasPayloadTestStore(t *testing.T) *ForkChoiceStore {
	t.Helper()
	cfg := gloasTestConfig()
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(1))
	// The production cache tracks which beacon roots still reference an execution hash after eviction.
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, nil, nil, nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	return store
}

func prepareEmbeddedPtcVoteBlock(
	t *testing.T,
	configuredPtcSize uint64,
	committee []uint64,
	selectedPositions []int,
	payloadValidated bool,
	beforeBlock func(*ForkChoiceStore, common.Hash),
) (*ForkChoiceStore, common.Hash, *cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg := gloasTestConfig()
	cfg.PtcSize = configuredPtcSize
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(1))
	ptcSize := configuredPtcSize
	if ptcSize == 0 {
		ptcSize = clparams.MaxPtcSize
	}
	ptcWindow := solid.NewUint64VectorOfVectors(int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch), int(ptcSize))
	ptc := ptcWindow.Get(int(cfg.SlotsPerEpoch + anchor.Slot()%cfg.SlotsPerEpoch))
	for i, validatorIndex := range committee {
		ptc.Set(i, validatorIndex)
	}
	anchor.SetPtcWindow(ptcWindow)
	anchorRoot, err := anchor.BlockRoot()
	require.NoError(t, err)

	baseState, err := anchor.Copy()
	require.NoError(t, err)
	postState, err := anchor.Copy()
	require.NoError(t, err)
	require.NoError(t, postState.SetSlot(2))
	parent := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	parent.Block.Slot = anchor.Slot()
	graph := &embeddedPtcVoteForkGraph{
		getFinalizedExecutionHashForkGraph: &getFinalizedExecutionHashForkGraph{
			blocks:     map[common.Hash]*cltypes.SignedBeaconBlock{anchorRoot: parent},
			headers:    map[common.Hash]*cltypes.BeaconBlockHeader{anchorRoot: {Slot: 1}},
			states:     map[common.Hash]*state.CachingBeaconState{anchorRoot: baseState},
			anchorRoot: anchorRoot,
			anchorSlot: 1,
		},
		postState: postState,
		envelopes: map[common.Hash]bool{anchorRoot: true},
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	store, err := NewForkChoiceStore(
		clock,
		anchor,
		nil,
		pool.NewOperationsPool(&cfg),
		graph,
		beaconevents.NewEventEmitter(),
		synced_data.NewSyncedDataManager(&cfg, true),
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	if beforeBlock != nil {
		store.OnTick(cfg.SecondsPerSlot * 1000)
		beforeBlock(store, anchorRoot)
	}
	store.OnTick(2 * cfg.SecondsPerSlot * 1000)
	if payloadValidated {
		store.payloadStatusByRoot.Add(anchorRoot, execution_client.PayloadStatusValidated)
	}

	child := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	child.Block.Slot = 2
	child.Block.ParentRoot = anchorRoot
	votes := solid.NewBitVector(int(ptcSize))
	for _, position := range selectedPositions {
		require.NoError(t, votes.SetBitAt(position, true))
	}
	child.Block.Body.PayloadAttestations.Append(&cltypes.PayloadAttestation{
		AggregationBits: votes,
		Data: &cltypes.PayloadAttestationData{
			BeaconBlockRoot:   anchorRoot,
			Slot:              1,
			PayloadPresent:    false,
			BlobDataAvailable: false,
		},
	})

	return store, anchorRoot, child
}

func TestValidateParentPayloadPathWithRejectedAnchor(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.GloasForkEpoch = 0
	cfg.InitializeForkSchedule()
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(64))
	anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 64})
	bid := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion).Body.SignedExecutionPayloadBid.Message
	bid.Slot = 64
	bid.BlockHash = common.Hash{1}
	bid.ParentBlockHash = common.Hash{2}
	anchor.SetLatestExecutionPayloadBid(bid)
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	root := graph.AnchorRoot()
	_, hasBlock := graph.GetBlock(root)
	require.False(t, hasBlock)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(&cfg), graph, nil, nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	store.RejectEnvelope(root)
	require.True(t, store.IsEnvelopeRejected(root))

	for _, test := range []struct {
		name       string
		parentHash common.Hash
		wantErr    bool
	}{
		{name: "FULL", parentHash: bid.BlockHash, wantErr: true},
		{name: "EMPTY", parentHash: bid.ParentBlockHash},
		{name: "unrelated execution parent", parentHash: common.Hash{3}, wantErr: true},
	} {
		for _, requireEngineAcceptance := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/requireEngineAcceptance=%t", test.name, requireEngineAcceptance), func(t *testing.T) {
				child := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion)
				child.Slot = 65
				child.ParentRoot = root
				child.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = test.parentHash

				err := store.validateParentPayloadPath(child, requireEngineAcceptance)
				if test.wantErr {
					require.Error(t, err)
					require.NotErrorIs(t, err, ErrParentEnvelopePending)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestValidateParentPayloadPathWithInvalidAnchorAfterCacheEviction(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.GloasForkEpoch = 0
	cfg.InitializeForkSchedule()
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(64))
	anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 64})
	bid := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion).Body.SignedExecutionPayloadBid.Message
	bid.Slot = 64
	bid.BlockHash = common.Hash{1}
	bid.ParentBlockHash = common.Hash{2}
	anchor.SetLatestExecutionPayloadBid(bid)
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	root := graph.AnchorRoot()
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(&cfg), graph, nil, nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	store.MarkPayloadInvalid(root, bid.BlockHash)
	require.True(t, store.executionHashMarkedInvalid(bid.BlockHash))

	store.verifiedExecutionPayloadHashes.Resize(1)
	store.verifiedExecutionPayloadHashes.Add(common.Hash{3}, common.Hash{4})
	_, marked := store.invalidatedExecutionPayloads.Load(bid.BlockHash)
	require.False(t, marked, "evicting the last root mapping removes the hash verdict")
	store.executionPayloadStatus.Resize(1)
	store.executionPayloadStatus.Add(common.Hash{4}, execution_client.PayloadStatusValidated)
	store.payloadStatusByRoot.Resize(1)
	store.payloadStatusByRoot.Add(common.Hash{3}, execution_client.PayloadStatusValidated)
	require.False(t, store.executionHashMarkedInvalid(bid.BlockHash))
	require.False(t, store.payloadStatusByRoot.Contains(root))
	require.True(t, store.IsBlockInvalid(root))
	_, retained := graph.GetHeader(root)
	require.True(t, retained)

	for _, test := range []struct {
		name       string
		parentHash common.Hash
		invalid    bool
	}{
		{name: "FULL", parentHash: bid.BlockHash, invalid: true},
		{name: "EMPTY", parentHash: bid.ParentBlockHash},
	} {
		for _, requireEngineAcceptance := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/requireEngineAcceptance=%t", test.name, requireEngineAcceptance), func(t *testing.T) {
				child := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion)
				child.Slot = 65
				child.ParentRoot = root
				child.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = test.parentHash

				err := store.validateParentPayloadPath(child, requireEngineAcceptance)
				if test.invalid {
					require.ErrorContains(t, err, "parent execution payload is invalid")
					require.NotErrorIs(t, err, ErrParentEnvelopePending)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestParentPayloadPathWithPreGloasAnchorStateUpgradedToGloas(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()
	forkSlot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchor.SetSlot(forkSlot))
	anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: forkSlot - 1})
	bid := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion).Body.SignedExecutionPayloadBid.Message
	bid.Slot = forkSlot - 1
	bid.BlockHash = common.Hash{1}
	anchor.SetLatestExecutionPayloadBid(bid)
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(&cfg), graph, nil, nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	child := cltypes.NewBeaconBlock(&cfg, clparams.GloasVersion)
	child.Slot = forkSlot
	child.ParentRoot = graph.AnchorRoot()
	child.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = bid.BlockHash

	require.NoError(t, store.validateParentPayloadPath(child, true))
	require.Equal(t, cltypes.PayloadStatusEmpty, store.getParentPayloadStatus(child))
}

func TestNewForkChoiceStorePreservesAnchorExecutionPayloadBuilderIndex(t *testing.T) {
	for _, tc := range []struct {
		name         string
		version      clparams.StateVersion
		builderIndex uint64
		ok           bool
	}{
		{name: "pre-Gloas", version: clparams.FuluVersion},
		{name: "zero index", version: clparams.GloasVersion, ok: true},
		{name: "self build", version: clparams.GloasVersion, builderIndex: clparams.BuilderIndexSelfBuild, ok: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.GloasForkEpoch = 0
			cfg.InitializeForkSchedule()
			anchor := state.New(&cfg)
			anchor.SetVersion(tc.version)
			require.NoError(t, anchor.SetSlot(1))
			if tc.ok {
				anchor.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
					BuilderIndex:       tc.builderIndex,
					BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
				})
			}
			anchorRoot, err := anchor.BlockRoot()
			require.NoError(t, err)
			graph := &getFinalizedExecutionHashForkGraph{
				headers:    map[common.Hash]*cltypes.BeaconBlockHeader{anchorRoot: {Slot: anchor.Slot()}},
				anchorRoot: anchorRoot,
				anchorSlot: anchor.Slot(),
			}
			store, err := NewForkChoiceStore(
				eth_clock.NewEthereumClock(0, common.Hash{}, &cfg),
				anchor,
				nil,
				pool.NewOperationsPool(&cfg),
				graph,
				beaconevents.NewEventEmitter(),
				synced_data.NewSyncedDataManager(&cfg, true),
				nil,
				public_keys_registry.NewInMemoryPublicKeysRegistry(),
				validator_params.NewValidatorParams(),
				false,
				nil,
			)
			require.NoError(t, err)

			builderIndex, ok := store.AnchorExecutionPayloadBuilderIndex()
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				require.Equal(t, tc.builderIndex, builderIndex)
			}
		})
	}
}

func TestNewForkChoiceStoreSeedsAnchorExecutionHash(t *testing.T) {
	legacyHash := common.Hash{0x11}
	latestHash := common.Hash{0x22}
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
		slot    uint64
		want    common.Hash
	}{
		{name: "Fulu genesis", version: clparams.FuluVersion, want: legacyHash},
		{name: "Gloas genesis", version: clparams.GloasVersion, want: latestHash},
		{name: "Gloas checkpoint", version: clparams.GloasVersion, slot: 32, want: latestHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.GloasForkEpoch = 0
			cfg.InitializeForkSchedule()
			anchor := state.New(&cfg)
			anchor.SetVersion(tc.version)
			require.NoError(t, anchor.SetSlot(tc.slot))
			legacyHeader := cltypes.NewEth1Header(tc.version)
			legacyHeader.BlockHash = legacyHash
			anchor.SetLatestExecutionPayloadHeader(legacyHeader)
			anchor.SetLatestBlockHash(latestHash)
			if tc.version >= clparams.GloasVersion {
				anchor.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
					Slot:            tc.slot,
					ParentBlockHash: latestHash,
				})
			}
			anchorRoot, err := anchor.BlockRoot()
			require.NoError(t, err)
			graph := &getFinalizedExecutionHashForkGraph{
				headers:    map[common.Hash]*cltypes.BeaconBlockHeader{anchorRoot: {Slot: tc.slot}},
				anchorRoot: anchorRoot,
				anchorSlot: tc.slot,
			}
			store, err := NewForkChoiceStore(
				eth_clock.NewEthereumClock(0, common.Hash{}, &cfg), anchor, nil,
				pool.NewOperationsPool(&cfg), graph, beaconevents.NewEventEmitter(),
				synced_data.NewSyncedDataManager(&cfg, true), nil,
				public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(),
				false, nil,
			)
			require.NoError(t, err)

			requireAnchorHashes := func() {
				t.Helper()
				require.Equal(t, tc.want, store.GetEth1Hash(anchorRoot))
				require.Equal(t, tc.want, store.GetEth1Hash(common.Hash{}))
				require.Equal(t, tc.want, store.GetFinalizedExecutionHash(anchorRoot))
				require.Equal(t, tc.want, store.GetFinalizedExecutionHash(common.Hash{}))
			}
			requireAnchorHashes()
			// A long walk can evict the seeded entries.
			store.eth2Roots.Purge()
			requireAnchorHashes()
		})
	}
}

type headerOnlyAnchorForkGraph struct {
	fork_graph.ForkGraph
	root common.Hash
	slot uint64
}

type stateReadCountingForkGraph struct {
	fork_graph.ForkGraph
	reads int
}

func (g *stateReadCountingForkGraph) CurrentStateLocked(root common.Hash) *state.CachingBeaconState {
	g.reads++
	return g.ForkGraph.CurrentStateLocked(root)
}

func (g *stateReadCountingForkGraph) ReplayState(root common.Hash) (*state.CachingBeaconState, error) {
	g.reads++
	return g.ForkGraph.ReplayState(root)
}

func (g headerOnlyAnchorForkGraph) AnchorRoot() common.Hash { return g.root }
func (g headerOnlyAnchorForkGraph) AnchorSlot() uint64      { return g.slot }
func (g headerOnlyAnchorForkGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if root == g.root {
		return &cltypes.BeaconBlockHeader{Slot: g.slot}, true
	}
	return nil, false
}

func TestGetHeadNodeCachesHeaderOnlyAnchorFallback(t *testing.T) {
	anchorRoot := common.HexToHash("0xa1")
	store := &ForkChoiceStore{
		forkGraph: headerOnlyAnchorForkGraph{root: anchorRoot, slot: 42},
		beaconCfg: &clparams.MainnetBeaconConfig,
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.HexToHash("0xb2")})

	node, slot, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, anchorRoot, node.Root)
	require.Equal(t, cltypes.PayloadStatusPending, node.PayloadStatus)
	require.Equal(t, anchorRoot, store.headHash)
	require.Equal(t, uint64(42), store.headSlot)
	require.Equal(t, uint64(42), slot)
}

func TestGetHeadNodeDoesNotFailDuringCacheInvalidation(t *testing.T) {
	anchorRoot := common.HexToHash("0xa1")
	store := &ForkChoiceStore{
		forkGraph: headerOnlyAnchorForkGraph{root: anchorRoot, slot: 42},
		beaconCfg: &clparams.MainnetBeaconConfig,
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.HexToHash("0xb2")})
	require.NoError(t, func() error {
		_, _, err := store.GetHeadNode()
		return err
	}())

	stop := make(chan struct{})
	var invalidators sync.WaitGroup
	for range 16 {
		invalidators.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				store.mu.Lock()
				store.headHash = common.Hash{}
				store.headPayloadStatus = cltypes.PayloadStatusPending
				store.mu.Unlock()
			}
		})
	}
	t.Cleanup(func() {
		close(stop)
		invalidators.Wait()
	})

	for range 1_000 {
		node, slot, err := store.GetHeadNode()
		require.NoError(t, err)
		require.Equal(t, anchorRoot, node.Root)
		require.Equal(t, uint64(42), slot)
	}
}

func TestGetHeadOnceReusesCachedHead(t *testing.T) {
	store, graph := newHeadSnapshotTestStore()
	store.beaconCfg.GloasForkEpoch = store.beaconCfg.FarFutureEpoch
	store.beaconCfg.InitializeForkSchedule()

	root := common.HexToHash("0xbb")
	graph.headers[root] = &cltypes.BeaconBlockHeader{Slot: 10}
	wantHead := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}
	store.headHash = root
	store.headSlot = 10
	store.headPayloadStatus = cltypes.PayloadStatusFull
	store.weights = map[common.Hash]uint64{root: 17}

	head, slot, ok, err := store.getHeadOnce(nil, store.JustifiedCheckpoint(), false)

	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, wantHead, head)
	require.Equal(t, uint64(10), slot)
	require.Equal(t, map[common.Hash]uint64{root: 17}, store.weights)
	require.Equal(t, wantHead, store.selectedHead.Load().ForkChoiceNode)
}

func TestTryGetHeadNodeDoesNotWaitForStoreLock(t *testing.T) {
	store, _ := newHeadSnapshotTestStore()
	want := ForkChoiceNode{Root: common.HexToHash("0xbb"), PayloadStatus: cltypes.PayloadStatusFull}
	store.headHash = want.Root
	store.headSlot = 10
	store.headPayloadStatus = want.PayloadStatus

	store.mu.Lock()
	ok := tryGetHeadNodeWhileLockHeld(t, store, store.mu.Unlock)
	require.False(t, ok)

	got, ok := store.TryGetHeadNode()
	require.True(t, ok)
	require.Equal(t, want, got)

	store.mu.Lock()
	store.headHash = common.Hash{}
	ok = tryGetHeadNodeWhileLockHeld(t, store, store.mu.Unlock)
	require.False(t, ok)

	store.mu.RLock()
	ok = tryGetHeadNodeWhileLockHeld(t, store, store.mu.RUnlock)
	require.False(t, ok)
}

func tryGetHeadNodeWhileLockHeld(t *testing.T, store *ForkChoiceStore, unlock func()) bool {
	t.Helper()
	done := make(chan bool, 1)
	go func() {
		_, ok := store.TryGetHeadNode()
		done <- ok
	}()
	select {
	case ok := <-done:
		unlock()
		return ok
	case <-time.After(100 * time.Millisecond):
		unlock()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("TryGetHeadNode did not return after the lock was released")
		}
		t.Fatal("TryGetHeadNode waited for the store lock")
		return false
	}
}

func TestTryGetHeadNodeDoesNotWaitForPreGloasRecomputeLock(t *testing.T) {
	store, _ := newHeadSnapshotTestStore()
	store.beaconCfg.GloasForkEpoch = store.beaconCfg.FarFutureEpoch
	store.beaconCfg.InitializeForkSchedule()
	store.mu.RLock()

	ok := tryGetHeadNodeWhileLockHeld(t, store, store.mu.RUnlock)

	require.False(t, ok)
}

func TestTryGetHeadNodeDoesNotWaitForAnchorLock(t *testing.T) {
	anchorRoot := common.HexToHash("0xa1")
	store := &ForkChoiceStore{
		forkGraph: headerOnlyAnchorForkGraph{root: anchorRoot, slot: 42},
		beaconCfg: &clparams.MainnetBeaconConfig,
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.HexToHash("0xb2")})
	store.mu.RLock()

	ok := tryGetHeadNodeWhileLockHeld(t, store, store.mu.RUnlock)

	require.False(t, ok)
}

func TestTryGetHeadNodeRequiresCachedCheckpointState(t *testing.T) {
	for _, tc := range []struct {
		name     string
		preGloas bool
	}{
		{name: "Gloas"},
		{name: "pre-Gloas", preGloas: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, graph := newHeadSnapshotTestStore()
			if tc.preGloas {
				store.beaconCfg.GloasForkEpoch = store.beaconCfg.FarFutureEpoch
				store.beaconCfg.InitializeForkSchedule()
			}
			countingGraph := &stateReadCountingForkGraph{ForkGraph: graph}
			store.forkGraph = countingGraph
			checkpoint := store.JustifiedCheckpoint()
			store.checkpointStates.Delete(checkpoint)

			_, ok := store.TryGetHeadNode()

			require.False(t, ok)
			require.Zero(t, countingGraph.reads)
			_, cached := store.checkpointStates.Load(checkpoint)
			require.False(t, cached)
		})
	}
}

func TestTryGetHeadNodeRecomputesFromCachedCheckpointState(t *testing.T) {
	for _, tc := range []struct {
		name     string
		preGloas bool
	}{
		{name: "Gloas"},
		{name: "pre-Gloas", preGloas: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := newHeadSnapshotTestStore()
			if tc.preGloas {
				store.beaconCfg.GloasForkEpoch = store.beaconCfg.FarFutureEpoch
				store.beaconCfg.InitializeForkSchedule()
			}
			want, _, err := store.GetHeadNode()
			require.NoError(t, err)
			store.mu.Lock()
			store.headHash = common.Hash{}
			store.mu.Unlock()

			got, ok := store.TryGetHeadNode()

			require.True(t, ok)
			require.Equal(t, want, got)
		})
	}
}

func TestTryGetHeadNodeRecomputesAnchorFallback(t *testing.T) {
	anchorRoot := common.HexToHash("0xa1")
	store := &ForkChoiceStore{
		forkGraph: headerOnlyAnchorForkGraph{root: anchorRoot, slot: 42},
		beaconCfg: &clparams.MainnetBeaconConfig,
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.HexToHash("0xb2")})

	head, ok := store.TryGetHeadNode()

	require.True(t, ok)
	require.Equal(t, anchorRoot, head.Root)
	require.Equal(t, cltypes.PayloadStatusPending, head.PayloadStatus)
}

func TestBlockProcessingTracksQueuedAndOverlappingImports(t *testing.T) {
	store := &ForkChoiceStore{}
	require.False(t, store.BlockProcessing())
	draining := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	store.queuedEmits = []func(){func() {
		close(draining)
		<-resume
	}}
	store.mu.Lock()
	unlock := sync.OnceFunc(store.mu.Unlock)
	results := make(chan error, 2)
	var imports sync.WaitGroup
	t.Cleanup(func() {
		unlock()
		release()
		imports.Wait()
	})
	for range 2 {
		imports.Go(func() {
			results <- store.OnBlock(t.Context(), nil, false, false, false)
		})
	}

	require.Eventually(t, func() bool { return store.blocksProcessing.Load() == 2 }, 5*time.Second, time.Millisecond)
	require.True(t, store.BlockProcessing(), "imports waiting for the store lock must be visible")
	unlock()
	select {
	case <-draining:
	case <-time.After(5 * time.Second):
		t.Fatal("import did not drain its queued work")
	}
	select {
	case err := <-results:
		require.ErrorContains(t, err, "missing beacon block")
	case <-time.After(5 * time.Second):
		t.Fatal("overlapping import did not finish")
	}
	require.True(t, store.BlockProcessing(), "one completed import must not hide another active import")

	release()
	select {
	case err := <-results:
		require.ErrorContains(t, err, "missing beacon block")
	case <-time.After(5 * time.Second):
		t.Fatal("import did not finish after its queued work")
	}
	require.False(t, store.BlockProcessing(), "early returns must release the import count")
}

func TestGetFinalizedExecutionHash(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 1
	cache, err := lru.New[common.Hash, common.Hash](16)
	require.NoError(t, err)

	gloasBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	gloasBlock.Block.Slot = 1
	gloasRoot := common.Hash{0x01}
	gloasParentBlockHash := common.Hash{0xaa}
	gloasFallbackHash := common.Hash{0xbb}
	gloasBlock.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = gloasParentBlockHash
	cache.Add(gloasRoot, gloasFallbackHash)

	preGloasBlock := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	preGloasBlock.Block.Slot = 2
	preGloasRoot := common.Hash{0x02}
	preGloasExecutionHash := common.Hash{0xcc}
	cache.Add(preGloasRoot, preGloasExecutionHash)

	missingRoot := common.Hash{0x03}
	missingExecutionHash := common.Hash{0xdd}
	cache.Add(missingRoot, missingExecutionHash)

	anchorRoot := common.Hash{0x04}
	anchorBid := &cltypes.ExecutionPayloadBid{
		Slot:            cfg.SlotsPerEpoch,
		BlockHash:       common.Hash{0xee},
		ParentBlockHash: common.Hash{0xff},
	}
	cache.Add(anchorRoot, anchorBid.BlockHash)

	store := &ForkChoiceStore{
		beaconCfg: &cfg,
		forkGraph: &getFinalizedExecutionHashForkGraph{
			blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
				gloasRoot:    gloasBlock,
				preGloasRoot: preGloasBlock,
			},
			anchorRoot: anchorRoot,
			anchorSlot: anchorBid.Slot,
		},
		eth2Roots:                 cache,
		anchorExecutionPayloadBid: anchorBid,
	}

	require.Equal(t, gloasParentBlockHash, store.GetFinalizedExecutionHash(gloasRoot))
	require.Equal(t, preGloasExecutionHash, store.GetFinalizedExecutionHash(preGloasRoot))
	require.Equal(t, missingExecutionHash, store.GetFinalizedExecutionHash(missingRoot))
	t.Run("Gloas anchor", func(t *testing.T) {
		require.Equal(t, anchorBid.ParentBlockHash, store.GetFinalizedExecutionHash(anchorRoot))
	})
	t.Run("pre-Gloas anchor with upgraded state", func(t *testing.T) {
		anchorBid.Slot--
		require.Equal(t, anchorBid.BlockHash, store.GetFinalizedExecutionHash(anchorRoot))
	})
}

func TestAddChainSegmentDoesNotQueueLightClientEventsOnError(t *testing.T) {
	insertErr := errors.New("invalid block")
	update := &cltypes.LightClientUpdate{}
	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{
			afterUpdate:           update,
			addChainSegmentStatus: fork_graph.InvalidBlock,
			addChainSegmentErr:    insertErr,
		},
		emitters: beaconevents.NewEventEmitter(),
	}
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.AltairVersion)

	_, status, err := store.addChainSegmentAndQueueLightClientEvents(block, true)

	require.ErrorIs(t, err, insertErr)
	require.Equal(t, fork_graph.InvalidBlock, status)
	require.Empty(t, store.queuedEmits)
}

func TestAddChainSegmentQueuesLightClientEventsOnSuccess(t *testing.T) {
	update := cltypes.NewLightClientUpdate(clparams.AltairVersion, &clparams.MainnetBeaconConfig)
	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{
			afterUpdate:           update,
			addChainSegmentStatus: fork_graph.Success,
		},
		emitters: beaconevents.NewEventEmitter(),
	}
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.AltairVersion)

	_, status, err := store.addChainSegmentAndQueueLightClientEvents(block, true)

	require.NoError(t, err)
	require.Equal(t, fork_graph.Success, status)
	require.Len(t, store.queuedEmits, 1)
}

// Light client events take the fork of the update's attested header, which at a fork boundary is older than the
// block's.
func TestLightClientEventsTakeTheAttestedHeaderFork(t *testing.T) {
	update := cltypes.NewLightClientUpdate(clparams.DenebVersion, &clparams.MainnetBeaconConfig)
	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{
			afterUpdate:           update,
			afterFinalityUpdate:   update,
			addChainSegmentStatus: fork_graph.Success,
		},
		emitters: beaconevents.NewEventEmitter(),
	}
	events := make(chan *beaconevents.EventStream, 2)
	subscription := store.emitters.State().Subscribe(events)
	defer subscription.Unsubscribe()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)

	_, _, err := store.addChainSegmentAndQueueLightClientEvents(block, true)
	require.NoError(t, err)
	require.Len(t, store.queuedEmits, 1)
	store.queuedEmits[0]()

	finality := (<-events).Data.(*beaconevents.LightClientFinalityUpdateData)
	optimistic := (<-events).Data.(*beaconevents.LightClientOptimisticUpdateData)
	require.Equal(t, clparams.DenebVersion.String(), finality.Version)
	require.Equal(t, clparams.DenebVersion.String(), optimistic.Version)
}

// An update without finality is only an optimistic update: no finality event is sent for it.
func TestLightClientUpdateWithoutFinalitySendsOnlyTheOptimisticEvent(t *testing.T) {
	update := cltypes.NewLightClientUpdate(clparams.DenebVersion, &clparams.MainnetBeaconConfig)
	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{
			afterUpdate:           update,
			addChainSegmentStatus: fork_graph.Success,
		},
		emitters: beaconevents.NewEventEmitter(),
	}
	events := make(chan *beaconevents.EventStream, 2)
	subscription := store.emitters.State().Subscribe(events)
	defer subscription.Unsubscribe()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)

	_, _, err := store.addChainSegmentAndQueueLightClientEvents(block, true)
	require.NoError(t, err)
	require.Len(t, store.queuedEmits, 1)
	store.queuedEmits[0]()

	require.IsType(t, &beaconevents.LightClientOptimisticUpdateData{}, (<-events).Data)
	require.Empty(t, events)
}

// A newer finalized checkpoint settles the fork graph's light client update candidates, once.
func TestUpdateCheckpointsKeepsFinalizedLightClientUpdates(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedRoot := common.Hash{0x51}
	graph := &getFinalizedExecutionHashForkGraph{headers: map[common.Hash]*cltypes.BeaconBlockHeader{finalizedRoot: {}}}
	store := &ForkChoiceStore{forkGraph: graph, beaconCfg: &cfg, emitters: beaconevents.NewEventEmitter()}
	store.justifiedCheckpoint.Store(solid.Checkpoint{})
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	store.updateCheckpoints(solid.Checkpoint{}, solid.Checkpoint{Epoch: 2, Root: finalizedRoot})
	store.updateCheckpoints(solid.Checkpoint{}, solid.Checkpoint{Epoch: 2, Root: finalizedRoot})

	require.Equal(t, []common.Hash{finalizedRoot}, graph.keptLightClientRoots)
}

func TestHeadStaysWhenJustifiedAndFinalizedRootsAreEqual(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			store, graph := newHeadSnapshotTestStore()
			cfg := store.beaconCfg
			if version < clparams.GloasVersion {
				cfg.GloasForkEpoch = cfg.FarFutureEpoch
				cfg.InitializeForkSchedule()
			}
			addBlock := func(root, parent common.Hash, slot uint64) {
				block := cltypes.NewSignedBeaconBlock(cfg, version)
				block.Block.Slot = slot
				block.Block.ParentRoot = parent
				graph.headers[root] = block.SignedBeaconBlockHeader().Header
				graph.blocks[root] = block
				store.updateChildren(slot-1, parent, root)
			}
			old, finalized, late, head := common.Hash{0x1}, common.Hash{0x2}, common.Hash{0x3}, common.Hash{0x4}
			finalizedSlot := cfg.SlotsPerEpoch
			headSlot := 2*cfg.SlotsPerEpoch + 1
			addBlock(finalized, old, finalizedSlot)
			addBlock(head, finalized, headSlot)
			addBlock(late, finalized, finalizedSlot+1)
			justified := solid.Checkpoint{Epoch: 2, Root: finalized}
			graph.currentJustified = justified
			store.unrealizedJustifications.Store(head, justified)
			store.checkpointStates.Store(justified, &checkpointState{beaconConfig: cfg})
			store.setTimeWithSlotStartsRun(headSlot * cfg.SecondsPerSlot * 1000)
			store.emitters = beaconevents.NewEventEmitter()

			store.mu.Lock()
			store.updateCheckpoints(justified, solid.Checkpoint{Epoch: 1, Root: finalized})
			store.mu.Unlock()

			got, slot, err := store.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, head, got.Root)
			require.Equal(t, headSlot, slot)
			require.Empty(t, store.children(old))
		})
	}
}

// The updates are looked up on the selected head's chain, and only among settled updates without a selected head.
func TestGetLightClientUpdatesUsesTheSelectedHead(t *testing.T) {
	graph := &getFinalizedExecutionHashForkGraph{}
	store := &ForkChoiceStore{forkGraph: graph}

	store.GetLightClientUpdates(1, 3)
	store.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: common.Hash{0x61}}})
	store.GetLightClientUpdates(1, 3)

	require.Equal(t, []common.Hash{{}, {0x61}}, graph.lightClientHeads)
}

func TestUpdateCheckpointsPrunesOperationsWithExactFinalizedState(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	finalizedRoot := common.Hash{0x42}
	finalizedState := state.New(&cfg)
	require.NoError(t, finalizedState.SetSlot(2*cfg.SlotsPerEpoch))
	validator := solid.NewValidatorFromParameters(
		common.Bytes48{},
		common.Hash{},
		cfg.MaxEffectiveBalance,
		false,
		0,
		0,
		3,
		cfg.FarFutureEpoch,
	)
	require.NoError(t, finalizedState.AddValidator(validator, cfg.MaxEffectiveBalance))

	operationsPool := pool.NewOperationsPool(&cfg)
	exit := &cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 0},
	}
	operationsPool.VoluntaryExitsPool.Insert(0, exit)
	graph := &getFinalizedExecutionHashForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			finalizedRoot: {},
		},
		states: map[common.Hash]*state.CachingBeaconState{
			finalizedRoot: finalizedState,
		},
		getStateStarted: make(chan common.Hash, 1),
		getStateRelease: make(chan struct{}),
	}
	store := &ForkChoiceStore{
		forkGraph:      graph,
		operationsPool: operationsPool,
		beaconCfg:      &cfg,
		emitters:       beaconevents.NewEventEmitter(),
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{})
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	store.updateCheckpoints(
		solid.Checkpoint{},
		solid.Checkpoint{Epoch: 2, Root: finalizedRoot},
	)
	require.Empty(t, graph.stateRoots())

	drained := make(chan struct{})
	go func() {
		store.drainQueuedWork()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(time.Second):
		close(graph.getStateRelease)
		<-drained
		t.Fatal("drainQueuedWork waited for finalized operation pruning")
	}

	require.Equal(t, finalizedRoot, waitForStateLoad(t, graph.getStateStarted))
	require.True(t, operationsPool.VoluntaryExitsPool.Has(0))
	close(graph.getStateRelease)
	require.Eventually(t, func() bool {
		return !operationsPool.VoluntaryExitsPool.Has(0)
	}, time.Second, time.Millisecond)
	require.Equal(t, []common.Hash{finalizedRoot}, graph.stateRoots())
	requireOperationPrunerIdle(t, store)
}

func TestAllAttesterSlashingIndicesSeen(t *testing.T) {
	store := &ForkChoiceStore{
		seenAttesterSlashingIndices: []byte{0b00000110},
	}

	require.True(t, store.allAttesterSlashingIndicesSeen([]uint64{1, 2}))
	require.False(t, store.allAttesterSlashingIndicesSeen([]uint64{1, 3}))
	require.True(t, store.allAttesterSlashingIndicesSeen(nil))
}

func TestAttesterSlashingRejectsDisjointIndices(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := attesterSlashingTestStore(state.New(&cfg))
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{2}),
		},
	}

	err := store.OnAttesterSlashing(slashing, false, false)

	require.ErrorIs(t, err, ErrAttesterSlashingEmptyIntersection)
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAttesterSlashingSeenCheckPrecedesValidation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := attesterSlashingTestStore(state.New(&cfg))
	store.seenAttesterSlashingIndices = []byte{0b00000010}
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
	}

	err := store.OnAttesterSlashing(slashing, false, false)

	require.ErrorIs(t, err, ErrIgnore)
}

// A slashing whose indices were all already seen is ignored without the fork-choice write lock, so such
// messages cannot hold up block and attestation processing.
func TestOnAttesterSlashingIgnoresSeenIndicesWithoutWriteLock(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := &ForkChoiceStore{
		operationsPool:              pool.NewOperationsPool(&cfg),
		seenAttesterSlashingIndices: []byte{0b00000010},
	}
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
	}
	store.mu.RLock()
	done := make(chan error, 1)
	go func() { done <- store.OnAttesterSlashing(slashing, false, false) }()
	select {
	case err := <-done:
		store.mu.RUnlock()
		require.ErrorIs(t, err, ErrIgnore)
	case <-time.After(time.Second):
		t.Fatal("OnAttesterSlashing waited for the fork-choice write lock")
	}
}

func TestAttesterSlashingSeenCheckHandlesUnsortedIndices(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := attesterSlashingTestStore(state.New(&cfg))
	store.seenAttesterSlashingIndices = []byte{0b00000010}
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{2, 1}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
		},
	}

	err := store.OnAttesterSlashing(slashing, false, false)

	require.ErrorIs(t, err, ErrIgnore)
}

func TestAttesterSlashingRejectsIndicesOverLimitBeforeSeenCheck(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := attesterSlashingTestStore(state.New(&cfg))
	store.seenAttesterSlashingIndices = []byte{0b00000010}
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(1, []uint64{2, 1}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(1, []uint64{1}),
		},
	}

	err := store.OnAttesterSlashing(slashing, false, false)

	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAttesterSlashingSeenCheckHandlesHugeIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := attesterSlashingTestStore(state.New(&cfg))
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1 << 63}),
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1 << 63}),
		},
	}

	var err error
	require.NotPanics(t, func() {
		err = store.OnAttesterSlashing(slashing, false, false)
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAttesterSlashingRejectsWhenNoValidatorIsSlashable(t *testing.T) {
	store, _, slashing := attesterSlashingFixture(t, true)

	err := store.OnAttesterSlashing(slashing, true, false)

	require.EqualError(t, err, "no slashable validators in intersection")
	require.False(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
	require.True(t, store.isUnequivocating(0))
	require.True(t, store.isUnequivocating(1))
}

func TestAttesterSlashingAcceptsWhenAnyValidatorIsSlashable(t *testing.T) {
	store, _, slashing := attesterSlashingFixture(t, false)

	err := store.OnAttesterSlashing(slashing, true, false)

	require.NoError(t, err)
	require.True(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
}

func TestAttesterSlashingIgnoresPooledSlashingBeforeValidation(t *testing.T) {
	store, _, valid := attesterSlashingFixture(t, false)
	invalid := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{AttestingIndices: valid.Attestation_1.AttestingIndices},
		Attestation_2: &cltypes.IndexedAttestation{AttestingIndices: valid.Attestation_2.AttestingIndices},
	}
	store.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(invalid), valid)

	require.ErrorIs(t, store.OnAttesterSlashing(invalid, false, false), ErrIgnore)
}

func TestAttesterSlashingValidatesSeenSlashingWhenRequested(t *testing.T) {
	store, _, valid := attesterSlashingFixture(t, false)
	invalid := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{AttestingIndices: valid.Attestation_1.AttestingIndices},
		Attestation_2: &cltypes.IndexedAttestation{AttestingIndices: valid.Attestation_2.AttestingIndices},
	}
	store.markAttesterSlashingIndicesSeen([]uint64{0, 1})

	require.EqualError(t, store.OnAttesterSlashing(invalid, false, true), "invalid attester slashing data")
	require.ErrorIs(t, store.OnAttesterSlashing(valid, true, true), ErrIgnore)
	require.Empty(t, store.operationsPool.AttesterSlashingsPool.Raw())
}

func TestAttesterSlashingRejectsKnownSlashingWithoutSlashableValidators(t *testing.T) {
	store, _, slashing := attesterSlashingFixture(t, true)
	store.markAttesterSlashingIndicesSeen([]uint64{0, 1})

	require.EqualError(t, store.OnAttesterSlashing(slashing, true, true), "no slashable validators in intersection")
}

func attesterSlashingFixture(t testing.TB, secondValidatorSlashed bool) (*ForkChoiceStore, *state.CachingBeaconState, *cltypes.AttesterSlashing) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	for _, slashed := range []bool{true, secondValidatorSlashed} {
		validator := solid.NewValidatorFromParameters(
			common.Bytes48{},
			common.Hash{},
			cfg.MaxEffectiveBalance,
			slashed,
			0,
			0,
			cfg.FarFutureEpoch,
			cfg.FarFutureEpoch,
		)
		require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{0, 1}),
			Data: &solid.AttestationData{
				BeaconBlockRoot: common.Hash{1},
				Target:          solid.Checkpoint{Epoch: 0},
			},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{0, 1}),
			Data: &solid.AttestationData{
				BeaconBlockRoot: common.Hash{2},
				Target:          solid.Checkpoint{Epoch: 0},
			},
		},
	}
	return attesterSlashingTestStore(s), s, slashing
}

func TestOnAttesterSlashingRejectsIncompleteOperation(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	store := &ForkChoiceStore{
		operationsPool: pool.NewOperationsPool(&cfg),
	}

	require.NotPanics(t, func() {
		require.Error(t, store.OnAttesterSlashing(&cltypes.AttesterSlashing{}, false, false))
	})
}

func TestOnAttesterSlashingIgnoresMissingJustifiedStateWhileSyncing(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	root := common.Hash{1}
	loadErr := errors.New("state storage unavailable")
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
			Data: &solid.AttestationData{
				Slot:   1,
				Target: solid.Checkpoint{Epoch: 1},
			},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
			Data: &solid.AttestationData{
				Slot:   2,
				Target: solid.Checkpoint{Epoch: 1},
			},
		},
	}
	largeIndices := make([]uint64, int(cfg.MaxValidatorsPerCommittee)+1)
	for i := range largeIndices {
		largeIndices[i] = uint64(i)
	}
	largeSlashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot), largeIndices),
			Data:             slashing.Attestation_1.Data,
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot), largeIndices),
			Data:             slashing.Attestation_2.Data,
		},
	}
	slashings := []struct {
		name     string
		slashing *cltypes.AttesterSlashing
	}{
		{name: "single index", slashing: slashing},
		{name: "electra capacity with pre-electra target", slashing: largeSlashing},
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "missing"},
		{name: "load error", err: loadErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &ForkChoiceStore{
				forkGraph:         &getFinalizedExecutionHashForkGraph{getStateErr: tc.err},
				operationsPool:    pool.NewOperationsPool(&cfg),
				syncedDataManager: synced_data.NewSyncedDataManager(&cfg, true),
			}
			store.justifiedCheckpoint.Store(solid.Checkpoint{Root: root})

			for _, slashingCase := range slashings {
				t.Run(slashingCase.name, func(t *testing.T) {
					err := store.OnAttesterSlashing(slashingCase.slashing, true, false)
					require.ErrorIs(t, err, synced_data.ErrNotSynced)
				})
			}
		})
	}
}

func TestOnAttesterSlashingRejectsInvalidSlashingWhileSyncing(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	root := common.Hash{1}
	data := &solid.AttestationData{}
	for _, slashingCase := range []struct {
		name          string
		slashing      *cltypes.AttesterSlashing
		errorContains string
	}{
		{
			name: "non-slashable data",
			slashing: &cltypes.AttesterSlashing{
				Attestation_1: &cltypes.IndexedAttestation{
					AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
					Data:             data,
				},
				Attestation_2: &cltypes.IndexedAttestation{
					AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
					Data:             data,
				},
			},
			errorContains: "attestation data is not slashable",
		},
		{
			name: "unsorted indices",
			slashing: &cltypes.AttesterSlashing{
				Attestation_1: &cltypes.IndexedAttestation{
					AttestingIndices: solid.NewRawUint64List(2048, []uint64{2, 1}),
					Data: &solid.AttestationData{
						Slot:   1,
						Target: solid.Checkpoint{Epoch: 1},
					},
				},
				Attestation_2: &cltypes.IndexedAttestation{
					AttestingIndices: solid.NewRawUint64List(2048, []uint64{1}),
					Data: &solid.AttestationData{
						Slot:   2,
						Target: solid.Checkpoint{Epoch: 1},
					},
				},
			},
			errorContains: "attesting indices are not sorted or are null",
		},
	} {
		t.Run(slashingCase.name, func(t *testing.T) {
			loadErr := errors.New("state storage unavailable")
			for _, tc := range []struct {
				name      string
				forkGraph *getFinalizedExecutionHashForkGraph
			}{
				{
					name: "available",
					forkGraph: &getFinalizedExecutionHashForkGraph{
						states: map[common.Hash]*state.CachingBeaconState{root: state.New(&cfg)},
					},
				},
				{name: "missing", forkGraph: &getFinalizedExecutionHashForkGraph{}},
				{name: "load error", forkGraph: &getFinalizedExecutionHashForkGraph{getStateErr: loadErr}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					store := &ForkChoiceStore{
						forkGraph:         tc.forkGraph,
						operationsPool:    pool.NewOperationsPool(&cfg),
						syncedDataManager: synced_data.NewSyncedDataManager(&cfg, true),
					}
					store.justifiedCheckpoint.Store(solid.Checkpoint{Root: root})

					err := store.OnAttesterSlashing(slashingCase.slashing, true, false)
					require.ErrorContains(t, err, slashingCase.errorContains)
					require.NotErrorIs(t, err, ErrIgnore)
					require.NotErrorIs(t, err, synced_data.ErrNotSynced)
				})
			}
		})
	}
}

func TestDrainQueuedWorkRetainsOperationsWhenFinalizedStateIsUnavailable(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	operationsPool := pool.NewOperationsPool(&cfg)
	exit := &cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 0},
	}
	operationsPool.VoluntaryExitsPool.Insert(0, exit)
	store := &ForkChoiceStore{
		forkGraph:      &getFinalizedExecutionHashForkGraph{},
		operationsPool: operationsPool,
	}
	store.queueOperationPrune(solid.Checkpoint{Epoch: 1, Root: common.Hash{1}})

	store.drainQueuedWork()

	requireOperationPrunerIdle(t, store)
	require.True(t, operationsPool.VoluntaryExitsPool.Has(0))
}

func TestDrainQueuedWorkSkipsOperationStateLoadWithoutPrunableOperations(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	graph := &getFinalizedExecutionHashForkGraph{}
	operationsPool := pool.NewOperationsPool(&cfg)
	operationsPool.AttestationsPool.Insert(common.Bytes96{1}, &solid.Attestation{})
	store := &ForkChoiceStore{
		forkGraph:      graph,
		operationsPool: operationsPool,
	}
	store.queueOperationPrune(solid.Checkpoint{Epoch: 1, Root: common.Hash{1}})

	store.drainQueuedWork()

	requireOperationPrunerIdle(t, store)
	require.Empty(t, graph.stateRoots())
}

func TestOperationPrunerCoalescesPendingFinalizedRoots(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	firstRoot := common.Hash{1}
	skippedRoot := common.Hash{2}
	latestRoot := common.Hash{3}
	graph := &getFinalizedExecutionHashForkGraph{
		states: map[common.Hash]*state.CachingBeaconState{
			firstRoot:  state.New(&cfg),
			latestRoot: state.New(&cfg),
		},
		getStateStarted: make(chan common.Hash, 3),
		getStateRelease: make(chan struct{}),
	}
	operationsPool := pool.NewOperationsPool(&cfg)
	operationsPool.VoluntaryExitsPool.Insert(0, &cltypes.SignedVoluntaryExit{
		VoluntaryExit: &cltypes.VoluntaryExit{ValidatorIndex: 0},
	})
	store := &ForkChoiceStore{
		forkGraph:      graph,
		operationsPool: operationsPool,
	}

	store.queueOperationPrune(solid.Checkpoint{Epoch: 1, Root: firstRoot})
	store.drainQueuedWork()
	require.Equal(t, firstRoot, waitForStateLoad(t, graph.getStateStarted))

	store.queueOperationPrune(solid.Checkpoint{Epoch: 3, Root: latestRoot})
	store.drainQueuedWork()
	store.queueOperationPrune(solid.Checkpoint{Epoch: 2, Root: skippedRoot})
	store.drainQueuedWork()
	close(graph.getStateRelease)
	require.Equal(t, latestRoot, waitForStateLoad(t, graph.getStateStarted))
	require.Eventually(t, func() bool {
		return len(graph.stateRoots()) == 2
	}, time.Second, time.Millisecond)
	require.Equal(t, []common.Hash{firstRoot, latestRoot}, graph.stateRoots())
	requireOperationPrunerIdle(t, store)
}

func requireOperationPrunerIdle(t *testing.T, store *ForkChoiceStore) {
	t.Helper()
	require.Eventually(t, func() bool {
		store.operationPruneMu.Lock()
		defer store.operationPruneMu.Unlock()
		return !store.operationPruneRunning && !store.operationPrunePending
	}, time.Second, time.Millisecond)
}

func waitForStateLoad(t *testing.T, started <-chan common.Hash) common.Hash {
	t.Helper()
	select {
	case root := <-started:
		return root
	case <-time.After(time.Second):
		t.Fatal("finalized state load did not start")
		return common.Hash{}
	}
}

func TestCheckpointStatesBoundedWithoutFinalization(t *testing.T) {
	checkpoints := checkpointStateCacheTestCheckpoints(maxCheckpointStates + 1)
	store := newCheckpointStateCacheTestStore(t, checkpoints, solid.Checkpoint{})

	for _, checkpoint := range checkpoints {
		_, err := store.getCheckpointState(checkpoint)
		require.NoError(t, err)
	}

	require.Equal(t, maxCheckpointStates, checkpointStateCacheLen(store))
	_, ok := store.checkpointStates.Load(checkpoints[0])
	require.False(t, ok)
}

func TestCheckpointStatesKeepJustStoredState(t *testing.T) {
	checkpoints := checkpointStateCacheTestCheckpoints(maxCheckpointStates + 1)
	justStored := checkpoints[0]
	store := newCheckpointStateCacheTestStore(t, checkpoints, solid.Checkpoint{})

	for _, checkpoint := range checkpoints[1:] {
		_, err := store.getCheckpointState(checkpoint)
		require.NoError(t, err)
	}
	justStoredState, err := store.getCheckpointState(justStored)
	require.NoError(t, err)

	cached, ok := store.checkpointStates.Load(justStored)
	require.True(t, ok)
	require.Same(t, justStoredState, cached)
	require.Equal(t, maxCheckpointStates, checkpointStateCacheLen(store))
}

func TestCheckpointStatesKeepCurrentJustified(t *testing.T) {
	checkpoints := checkpointStateCacheTestCheckpoints(maxCheckpointStates + 2)
	justified := checkpoints[0]
	store := newCheckpointStateCacheTestStore(t, checkpoints, justified)

	justifiedState, err := store.getCheckpointState(justified)
	require.NoError(t, err)
	for _, checkpoint := range checkpoints[1:] {
		_, err := store.getCheckpointState(checkpoint)
		require.NoError(t, err)
	}

	cached, ok := store.checkpointStates.Load(justified)
	require.True(t, ok)
	require.Same(t, justifiedState, cached)
	require.Equal(t, maxCheckpointStates, checkpointStateCacheLen(store))
}

func TestCheckpointStateBelowFinalizedKeepsFullCache(t *testing.T) {
	checkpoints := checkpointStateCacheTestCheckpoints(maxCheckpointStates + 1)
	belowFinalized, valid := checkpoints[0], checkpoints[1:]
	store := newCheckpointStateCacheTestStore(t, checkpoints, solid.Checkpoint{})
	store.finalizedCheckpoint.Store(valid[0])
	for _, checkpoint := range valid {
		_, err := store.getCheckpointState(checkpoint)
		require.NoError(t, err)
	}

	built, err := store.getCheckpointState(belowFinalized)
	require.NoError(t, err)
	require.NotNil(t, built)

	require.Equal(t, maxCheckpointStates, checkpointStateCacheLen(store))
	for _, checkpoint := range valid {
		_, ok := store.checkpointStates.Load(checkpoint)
		require.True(t, ok, "epoch %d", checkpoint.Epoch)
	}
}

type failOnceStateForkGraph struct {
	fork_graph.ForkGraph
	err   error
	calls int
}

func (g *failOnceStateForkGraph) ReplayState(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	g.calls++
	if g.calls == 1 {
		return nil, g.err
	}
	return g.ForkGraph.ReplayState(blockRoot)
}

func TestFailedCheckpointStateBuildIsNotCached(t *testing.T) {
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	graph := &failOnceStateForkGraph{ForkGraph: store.forkGraph, err: errors.New("state unavailable")}
	store.forkGraph = graph

	_, err := store.getCheckpointState(checkpoint)
	require.ErrorIs(t, err, graph.err)
	built, err := store.getCheckpointState(checkpoint)
	require.NoError(t, err)
	require.NotNil(t, built)
	require.Equal(t, 2, graph.calls)
}

func waitForCheckpointSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal(message)
	}
}

func TestCheckpointStateLockedJoinsUnlockedReplayBuild(t *testing.T) {
	type buildResult struct {
		state *checkpointState
		err   error
	}
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	graph := store.forkGraph.(*getFinalizedExecutionHashForkGraph)
	graph.getStateStarted = make(chan common.Hash, 2)
	graph.getStateRelease = make(chan struct{})

	unlockedDone := make(chan buildResult, 1)
	go func() {
		built, err := store.getCheckpointState(checkpoint)
		unlockedDone <- buildResult{state: built, err: err}
	}()
	waitForStateLoad(t, graph.getStateStarted)

	lockedStarted := make(chan struct{})
	lockedDone := make(chan buildResult, 1)
	go func() {
		store.mu.Lock()
		defer store.mu.Unlock()
		close(lockedStarted)
		built, err := store.getCheckpointStateLocked(checkpoint)
		lockedDone <- buildResult{state: built, err: err}
	}()
	waitForCheckpointSignal(t, lockedStarted, "locked checkpoint build did not start")
	time.Sleep(20 * time.Millisecond)
	close(graph.getStateRelease)

	var unlocked, locked buildResult
	select {
	case unlocked = <-unlockedDone:
	case <-time.After(time.Second):
		t.Fatal("unlocked checkpoint build did not finish")
	}
	select {
	case locked = <-lockedDone:
	case <-time.After(time.Second):
		t.Fatal("locked checkpoint build did not finish")
	}
	require.NoError(t, unlocked.err)
	require.NoError(t, locked.err)
	require.Len(t, graph.stateRoots(), 1)
	require.Same(t, unlocked.state, locked.state)
	cached, ok := store.checkpointStates.Load(checkpoint)
	require.True(t, ok)
	require.Same(t, unlocked.state, cached)
}

type currentOnceForkGraph struct {
	*getFinalizedExecutionHashForkGraph
	currentReads atomic.Int32
}

func (g *currentOnceForkGraph) CurrentStateLocked(root common.Hash) *state.CachingBeaconState {
	if g.currentReads.Add(1) > 1 {
		return nil
	}
	return g.getFinalizedExecutionHashForkGraph.CurrentStateLocked(root)
}

func TestCheckpointStateRootLeavingCurrentReplaysOnce(t *testing.T) {
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	fixture := store.forkGraph.(*getFinalizedExecutionHashForkGraph)
	fixture.currentStateRoot = checkpoint.Root
	fixture.getStateRelease = make(chan struct{})
	graph := &currentOnceForkGraph{getFinalizedExecutionHashForkGraph: fixture}
	store.forkGraph = graph

	unlockedDone := make(chan error, 1)
	go func() {
		_, err := store.getCheckpointState(checkpoint)
		unlockedDone <- err
	}()
	lockedDone := make(chan error, 1)
	go func() {
		for graph.currentReads.Load() == 0 {
			runtime.Gosched()
		}
		store.mu.Lock()
		defer store.mu.Unlock()
		_, err := store.getCheckpointStateLocked(checkpoint)
		lockedDone <- err
	}()
	time.AfterFunc(50*time.Millisecond, func() { close(fixture.getStateRelease) })

	for _, done := range []chan error{unlockedDone, lockedDone} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("checkpoint build did not finish")
		}
	}
	require.LessOrEqual(t, len(fixture.stateRoots()), 1)
}

func TestCurrentCheckpointFlightUsesStateBuiltWhileWaitingForLock(t *testing.T) {
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	store.forkGraph.(*getFinalizedExecutionHashForkGraph).currentStateRoot = checkpoint.Root

	store.mu.Lock()
	unlockedDone := make(chan *checkpointState, 1)
	go func() {
		built, err := store.getCheckpointState(checkpoint)
		assert.NoError(t, err)
		unlockedDone <- built
	}()
	time.Sleep(20 * time.Millisecond)
	locked, err := store.getCheckpointStateLocked(checkpoint)
	store.mu.Unlock()
	require.NoError(t, err)

	select {
	case unlocked := <-unlockedDone:
		require.Same(t, locked, unlocked)
	case <-time.After(time.Second):
		t.Fatal("unlocked checkpoint build did not finish")
	}
}

func currentStateCopyCount(t *testing.T) uint64 {
	t.Helper()
	metric := &dto.Metric{}
	require.NoError(t, currentStateCopy.Write(metric))
	return metric.GetSummary().GetSampleCount()
}

func TestConcurrentCurrentCheckpointStateMissesBuildOnce(t *testing.T) {
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	graph := store.forkGraph.(*getFinalizedExecutionHashForkGraph)
	graph.currentStateRoot = checkpoint.Root
	graph.currentStateStarted = make(chan struct{}, 4)
	graph.currentStateRelease = make(chan struct{})

	beforeCopies := currentStateCopyCount(t)
	results := make(chan *checkpointState, 4)
	errs := make(chan error, 4)
	for range 4 {
		go func() {
			built, err := store.getCheckpointState(checkpoint)
			results <- built
			errs <- err
		}()
	}
	waitForCheckpointSignal(t, graph.currentStateStarted, "current checkpoint copy did not start")
	time.Sleep(20 * time.Millisecond)
	close(graph.currentStateRelease)

	var first *checkpointState
	for range 4 {
		require.NoError(t, <-errs)
		built := <-results
		if first == nil {
			first = built
		} else {
			require.Same(t, first, built)
		}
	}
	require.Equal(t, uint64(1), currentStateCopyCount(t)-beforeCopies)
	cached, ok := store.checkpointStates.Load(checkpoint)
	require.True(t, ok)
	require.Same(t, first, cached)
}

func TestJustifiedPromotionWaitsForCheckpointStateEviction(t *testing.T) {
	current := solid.Checkpoint{Epoch: 1, Root: common.Hash{1}}
	promoted := solid.Checkpoint{Epoch: 2, Root: common.Hash{2}}
	store := newCheckpointStateCacheTestStore(t, nil, current)
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	requireWaitsForCheckpointStatesMu(t, store, func() {
		store.updateCheckpoints(promoted, solid.Checkpoint{})
	}, func() {
		require.Equal(t, current, store.justifiedCheckpoint.Load().(solid.Checkpoint))
	})
	require.Equal(t, promoted, store.justifiedCheckpoint.Load().(solid.Checkpoint))
}

func TestCheckpointStateEvictionWaitsForJustifiedPromotion(t *testing.T) {
	checkpoint := checkpointStateCacheTestCheckpoints(1)[0]
	store := newCheckpointStateCacheTestStore(t, []solid.Checkpoint{checkpoint}, solid.Checkpoint{})
	var loadedState *checkpointState
	var err error

	requireWaitsForCheckpointStatesMu(t, store, func() {
		loadedState, err = store.getCheckpointState(checkpoint)
	}, nil)
	require.NoError(t, err)

	cached, ok := store.checkpointStates.Load(checkpoint)
	require.True(t, ok)
	require.Same(t, loadedState, cached)
}

func requireWaitsForCheckpointStatesMu(t *testing.T, store *ForkChoiceStore, fn, whileBlocked func()) {
	t.Helper()
	store.checkpointStatesMu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			store.checkpointStatesMu.Unlock()
		}
	}()

	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		close(started)
		fn()
		close(done)
	}()
	<-started

	select {
	case <-done:
		t.Fatal("operation completed while checkpointStatesMu was held")
	case <-time.After(100 * time.Millisecond):
	}
	if whileBlocked != nil {
		whileBlocked()
	}

	store.checkpointStatesMu.Unlock()
	unlocked = true
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("operation did not finish after checkpointStatesMu was released")
	}
}

func checkpointStateCacheTestCheckpoints(count int) []solid.Checkpoint {
	checkpoints := make([]solid.Checkpoint, count)
	for i := range checkpoints {
		checkpoints[i] = solid.Checkpoint{Epoch: uint64(i + 1), Root: common.Hash{byte(i + 1)}}
	}
	return checkpoints
}

func newCheckpointStateCacheTestStore(t *testing.T, checkpoints []solid.Checkpoint, justified solid.Checkpoint) *ForkChoiceStore {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	graph := &getFinalizedExecutionHashForkGraph{states: make(map[common.Hash]*state.CachingBeaconState, len(checkpoints))}
	for _, checkpoint := range checkpoints {
		checkpointState := state.New(&cfg)
		require.NoError(t, checkpointState.SetSlot(checkpoint.Epoch*cfg.SlotsPerEpoch))
		graph.states[checkpoint.Root] = checkpointState
	}
	store := &ForkChoiceStore{
		beaconCfg:          &cfg,
		forkGraph:          graph,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
	}
	store.justifiedCheckpoint.Store(justified)
	return store
}

func checkpointStateCacheLen(store *ForkChoiceStore) int {
	count := 0
	store.checkpointStates.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

type getFinalizedExecutionHashForkGraph struct {
	blocks                map[common.Hash]*cltypes.SignedBeaconBlock
	headers               map[common.Hash]*cltypes.BeaconBlockHeader
	states                map[common.Hash]*state.CachingBeaconState
	getHeaderCalls        int
	getBlockCalls         int
	getStateMu            sync.Mutex
	getStateRoots         []common.Hash
	getStateStarted       chan common.Hash
	getStateRelease       chan struct{}
	getStateErr           error
	currentStateRoot      common.Hash
	currentStateStarted   chan struct{}
	currentStateRelease   chan struct{}
	beforeUpdate          *cltypes.LightClientUpdate
	afterUpdate           *cltypes.LightClientUpdate
	afterFinalityUpdate   *cltypes.LightClientUpdate
	lightClientHeads      []common.Hash
	addChainSegmentStatus fork_graph.ChainSegmentInsertionResult
	addChainSegmentErr    error
	addChainSegmentCalled bool
	anchorRoot            common.Hash
	anchorSlot            uint64
	lowestAvailableSlot   uint64
	currentJustified      solid.Checkpoint
	hasBlockEquivocation  bool
	keptLightClientRoots  []common.Hash
}

func (g *getFinalizedExecutionHashForkGraph) KeepFinalizedLightClientUpdates(finalized common.Hash) {
	g.keptLightClientRoots = append(g.keptLightClientRoots, finalized)
}

func (g *getFinalizedExecutionHashForkGraph) HasBlockEquivocation(uint64, uint64, common.Hash) bool {
	return g.hasBlockEquivocation
}

func TestOnBlockWithEquivocationCheckRejectsKnownGloasConflict(t *testing.T) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	graph := &getFinalizedExecutionHashForkGraph{
		headers:              map[common.Hash]*cltypes.BeaconBlockHeader{root: block.SignedBeaconBlockHeader().Header},
		hasBlockEquivocation: true,
	}
	store := &ForkChoiceStore{forkGraph: graph}

	err = store.OnBlockWithEquivocationCheck(t.Context(), block, true, true, false)
	require.ErrorContains(t, err, "conflicts with a previously validated proposal")
	require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
}

func (g *getFinalizedExecutionHashForkGraph) AddChainSegment(*cltypes.SignedBeaconBlock, bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	g.addChainSegmentCalled = true
	return nil, g.addChainSegmentStatus, g.addChainSegmentErr
}

func (g *getFinalizedExecutionHashForkGraph) BeginChainSegment(*cltypes.SignedBeaconBlock, common.Hash, bool) (*fork_graph.ChainSegment, fork_graph.ChainSegmentInsertionResult, error) {
	return nil, fork_graph.ReplayRequired, nil
}

func (g *getFinalizedExecutionHashForkGraph) CommitChainSegment(*fork_graph.ChainSegment) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	panic("BeginChainSegment never starts a segment")
}

func (g *getFinalizedExecutionHashForkGraph) SetNextEpochState(common.Hash, *state.CachingBeaconState) {
}

func (g *getFinalizedExecutionHashForkGraph) ViewNextEpochState(common.Hash, uint64, func(*state.CachingBeaconState) error) (bool, error) {
	return false, nil
}

func (g *getFinalizedExecutionHashForkGraph) GetHeader(blockRoot common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	g.getStateMu.Lock()
	g.getHeaderCalls++
	g.getStateMu.Unlock()
	header := g.headers[blockRoot]
	return header, header != nil
}

func (g *getFinalizedExecutionHashForkGraph) GetBlock(blockRoot common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	g.getStateMu.Lock()
	g.getBlockCalls++
	g.getStateMu.Unlock()
	block := g.blocks[blockRoot]
	return block, block != nil
}

func (g *getFinalizedExecutionHashForkGraph) RangeRetainedBlocks(visit func(common.Hash, *cltypes.BeaconBlock)) {
	for root, block := range g.blocks {
		visit(root, block.Block)
	}
}

func (g *getFinalizedExecutionHashForkGraph) HasBlockChildAtOrAfter(blockRoot common.Hash, slot uint64) bool {
	for _, block := range g.blocks {
		if block != nil && block.Block != nil && block.Block.ParentRoot == blockRoot && block.Block.Slot >= slot {
			return true
		}
	}
	return false
}

func (g *getFinalizedExecutionHashForkGraph) CurrentStateLocked(blockRoot common.Hash) *state.CachingBeaconState {
	if g.currentStateStarted != nil {
		select {
		case g.currentStateStarted <- struct{}{}:
		default:
		}
	}
	if g.currentStateRelease != nil {
		<-g.currentStateRelease
	}
	if blockRoot != g.currentStateRoot {
		return nil
	}
	return g.states[blockRoot]
}

func (g *getFinalizedExecutionHashForkGraph) ReplayState(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	g.getStateMu.Lock()
	g.getStateRoots = append(g.getStateRoots, blockRoot)
	g.getStateMu.Unlock()
	if g.getStateStarted != nil {
		g.getStateStarted <- blockRoot
	}
	if g.getStateRelease != nil {
		<-g.getStateRelease
	}
	if g.getStateErr != nil {
		return nil, g.getStateErr
	}
	return g.states[blockRoot], nil
}

func (g *getFinalizedExecutionHashForkGraph) stateRoots() []common.Hash {
	g.getStateMu.Lock()
	defer g.getStateMu.Unlock()
	return slices.Clone(g.getStateRoots)
}

func (g *getFinalizedExecutionHashForkGraph) forkGraphCalls() (int, int) {
	g.getStateMu.Lock()
	defer g.getStateMu.Unlock()
	return g.getHeaderCalls, g.getBlockCalls
}

func (g *getFinalizedExecutionHashForkGraph) GetCurrentJustifiedCheckpoint(common.Hash) (solid.Checkpoint, bool) {
	return g.currentJustified, true
}

func (g *getFinalizedExecutionHashForkGraph) GetFinalizedCheckpoint(common.Hash) (solid.Checkpoint, bool) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) GetSyncCommittees(uint64) (*solid.SyncCommittee, *solid.SyncCommittee, bool) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) MarkHeaderAsInvalid(common.Hash) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) IsBlockInvalid(common.Hash) bool {
	return false
}

func (g *getFinalizedExecutionHashForkGraph) FailedStateTransition(common.Hash) bool {
	return false
}

func (g *getFinalizedExecutionHashForkGraph) IsPayloadProcessed(common.Hash) bool { return false }
func (g *getFinalizedExecutionHashForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }
func (g *getFinalizedExecutionHashForkGraph) RejectEnvelope(common.Hash) bool     { return false }

func (g *getFinalizedExecutionHashForkGraph) MarkPayloadUnavailable(common.Hash) {}
func (g *getFinalizedExecutionHashForkGraph) MarkPayloadAvailable(common.Hash)   {}
func (g *getFinalizedExecutionHashForkGraph) IsPayloadUnavailable(common.Hash) bool {
	return false
}
func (g *getFinalizedExecutionHashForkGraph) MarkPayloadAccepted(common.Hash, bool) {}
func (g *getFinalizedExecutionHashForkGraph) ClearPayloadAccepted(common.Hash)      {}
func (g *getFinalizedExecutionHashForkGraph) PayloadAccepted(common.Hash) (bool, bool) {
	return false, false
}

func (g *getFinalizedExecutionHashForkGraph) AnchorSlot() uint64 {
	return g.anchorSlot
}

func (g *getFinalizedExecutionHashForkGraph) AnchorRoot() common.Hash {
	return g.anchorRoot
}

func (g *getFinalizedExecutionHashForkGraph) Prune(uint64) error {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) GetBlockRewards(common.Hash) (*eth2.BlockRewardsCollector, bool) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) LowestAvailableSlot() uint64 {
	return g.lowestAvailableSlot
}

func (g *getFinalizedExecutionHashForkGraph) GetLightClientBootstrap(common.Hash) (*cltypes.LightClientBootstrap, bool) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) NewestLightClientFinalityUpdate() *cltypes.LightClientUpdate {
	if g.addChainSegmentCalled {
		return g.afterFinalityUpdate
	}
	return nil
}

func (g *getFinalizedExecutionHashForkGraph) NewestLightClientUpdate() *cltypes.LightClientUpdate {
	if g.addChainSegmentCalled {
		return g.afterUpdate
	}
	return g.beforeUpdate
}

func (g *getFinalizedExecutionHashForkGraph) GetLightClientUpdates(_, _ uint64, head common.Hash) []*cltypes.LightClientUpdate {
	g.lightClientHeads = append(g.lightClientHeads, head)
	return nil
}

func (g *getFinalizedExecutionHashForkGraph) GetBalances(common.Hash) (solid.Uint64ListSSZ, error) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) GetValidatorSet(common.Hash) (*solid.ValidatorSet, error) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) GetCurrentParticipationIndicies(uint64) (*solid.ParticipationBitList, error) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) GetPreviousParticipationIndicies(uint64) (*solid.ParticipationBitList, error) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) HasBeaconStateOnDisk(common.Hash) bool {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) DumpBeaconStateOnDisk(common.Hash, *state.CachingBeaconState, bool) error {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) DumpEnvelopeOnDisk(common.Hash, *cltypes.SignedExecutionPayloadEnvelope) error {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	panic("not used")
}

func (g *getFinalizedExecutionHashForkGraph) HasEnvelope(common.Hash) bool {
	return false
}

// get_head attaches a child only under the payload variant its bid names, and offers FULL only
// when the payload is available. At the served head, a child on the other variant counts only
// while that variant is not a candidate.
func TestHasImportedDescendantAfterFollowsTheServedVariant(t *testing.T) {
	newStore := func(t *testing.T, childOnFull bool) (*ForkChoiceStore, common.Hash) {
		store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
		if !childOnFull {
			anchorBlock, ok := store.forkGraph.GetBlock(anchorRoot)
			require.True(t, ok)
			anchorBlock.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xe1}
		}
		want := cltypes.PayloadStatusEmpty
		if childOnFull {
			want = cltypes.PayloadStatusFull
		}
		require.Equal(t, want, store.getParentPayloadStatus(child.Block))
		return store, anchorRoot
	}
	serve := func(store *ForkChoiceStore, root common.Hash, status cltypes.PayloadStatus) {
		store.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: root, PayloadStatus: status}})
	}

	t.Run("served EMPTY, child on an available FULL", func(t *testing.T) {
		store, anchorRoot := newStore(t, true)
		store.MarkPayloadStatus(anchorRoot, common.Hash{0xe1}, execution_client.PayloadStatusValidated)
		serve(store, anchorRoot, cltypes.PayloadStatusEmpty)
		require.False(t, store.HasImportedDescendantAfter(anchorRoot, 0))
	})
	t.Run("served EMPTY, child on an unavailable FULL", func(t *testing.T) {
		store, anchorRoot := newStore(t, true)
		serve(store, anchorRoot, cltypes.PayloadStatusEmpty)
		require.True(t, store.HasImportedDescendantAfter(anchorRoot, 0))
	})
	t.Run("served FULL, child on FULL", func(t *testing.T) {
		store, anchorRoot := newStore(t, true)
		serve(store, anchorRoot, cltypes.PayloadStatusFull)
		require.True(t, store.HasImportedDescendantAfter(anchorRoot, 0))
	})
	t.Run("served FULL, child on EMPTY", func(t *testing.T) {
		store, anchorRoot := newStore(t, false)
		serve(store, anchorRoot, cltypes.PayloadStatusFull)
		require.False(t, store.HasImportedDescendantAfter(anchorRoot, 0))
	})
	t.Run("another root served", func(t *testing.T) {
		store, anchorRoot := newStore(t, false)
		serve(store, common.Hash{0x99}, cltypes.PayloadStatusFull)
		require.True(t, store.HasImportedDescendantAfter(anchorRoot, 0))
	})
}

// viabilityTree is a Gloas store whose justified checkpoint is at epoch 1 (root at slot 32), with
// one validator, at slot 128. add attaches a block on the parent's FULL or EMPTY variant.
type viabilityTree struct {
	store     *ForkChoiceStore
	graph     *headSnapshotForkGraph
	justified solid.Checkpoint
}

func newViabilityTree(t testing.TB) *viabilityTree {
	t.Helper()
	store, graph := newHeadSnapshotTestStore()
	justified := store.JustifiedCheckpoint()
	justified.Epoch = 1
	graph.blocks[justified.Root].Block.Slot = 32
	graph.headers[justified.Root].Slot = 32
	store.justifiedCheckpoint.Store(justified)
	store.setTimeWithSlotStartsRun(128 * store.beaconCfg.SecondsPerSlot * 1000)
	store.checkpointStates.Store(justified, &checkpointState{
		beaconConfig: store.beaconCfg, validatorSetSize: 1,
		balances: []uint64{32}, actives: []byte{1}, slasheds: []byte{0},
	})
	return &viabilityTree{store: store, graph: graph, justified: justified}
}

// add attaches root at slot on parent's FULL or EMPTY variant. viable sets whether its voting
// source matches the justified checkpoint.
func (v *viabilityTree) add(root, parent common.Hash, slot uint64, full, viable bool) {
	block := cltypes.NewSignedBeaconBlock(v.store.beaconCfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = parent
	bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
	bid.BlockHash = root
	parentBid := v.graph.blocks[parent].Block.Body.GetSignedExecutionPayloadBid().Message
	bid.ParentBlockHash = parentBid.ParentBlockHash
	if full {
		bid.ParentBlockHash = parentBid.BlockHash
	}
	v.graph.blocks[root] = block
	v.graph.headers[root] = block.SignedBeaconBlockHeader().Header
	v.store.updateChildren(v.graph.headers[parent].Slot, parent, root)
	source := solid.Checkpoint{}
	if viable {
		source = v.justified
	}
	v.store.unrealizedJustifications.Store(root, source)
}

func TestGloasHeadFallsBackWhenJustifiedParentPayloadIsInvalid(t *testing.T) {
	v := newViabilityTree(t)
	store, root := v.store, v.justified.Root
	store.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, store.beaconCfg)
	parentRoot, parentHash := common.Hash{1}, common.Hash{11}
	parent := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = parentHash
	v.graph.blocks[parentRoot] = parent
	v.graph.headers[parentRoot] = parent.SignedBeaconBlockHeader().Header
	justifiedBlock := v.graph.blocks[root].Block
	justifiedBlock.ParentRoot = parentRoot
	justifiedBlock.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = parentHash
	v.graph.headers[root] = v.graph.blocks[root].SignedBeaconBlockHeader().Header
	v.add(common.Hash{2}, root, 65, true, true)
	nodes, _, _ := store.getFilteredNodeTree(v.justified, store.Slot())
	require.NotEmpty(t, nodes)

	store.RecordGloasPayloadResult(parentRoot, &cltypes.Eth1Block{BlockHash: parentHash}, execution_client.PayloadStatusInvalidated, nil)
	nodes, _, _ = store.getFilteredNodeTree(v.justified, store.Slot())
	require.Empty(t, nodes)
	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
	require.True(t, store.IsHeadOptimistic())
}

func TestGloasHeadFallsBackWhenPrunedParentPayloadIsRejected(t *testing.T) {
	tree := newViabilityTree(t)
	store := tree.store
	store.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, store.beaconCfg)
	graph := optimisticTestGraph{
		payloadVoteForkGraph: payloadVoteForkGraph{ForkGraph: tree.graph, hasEnvelope: true, acceptedPayloads: make(map[common.Hash]bool)},
		cfg:                  store.beaconCfg,
		blocks:               tree.graph.blocks,
	}
	store.forkGraph = graph
	parentRoot, tip := common.Hash{1}, common.Hash{2}
	payload := &cltypes.Eth1Block{SlotNumber: 1, BlockHash: common.Hash{11}}
	graph.addBlock(parentRoot, payload)
	status, retained := store.RecordGloasPayloadResult(parentRoot, payload, execution_client.PayloadStatusNotValidated, nil)
	require.True(t, retained)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
	justified := graph.blocks[tree.justified.Root]
	justified.Block.ParentRoot = parentRoot
	justified.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = payload.BlockHash
	tree.graph.headers[tree.justified.Root] = justified.SignedBeaconBlockHeader().Header
	tree.add(tip, tree.justified.Root, 65, false, true)
	store.queuePrune(justified.Block.Slot)
	store.drainQueuedWork()
	require.False(t, graph.IsBlockRetained(parentRoot))

	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: tip, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
	require.Equal(t, payload.BlockHash, store.GetHeadExecutionHash(head))
	require.True(t, store.IsHeadOptimistic())

	require.True(t, store.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
	require.True(t, store.IsHeadOptimistic(), "the justified fallback must be published as optimistic")
	head, _, err = store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: tree.justified.Root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
}

func newForkBoundaryTree(t *testing.T) (*viabilityTree, common.Hash) {
	t.Helper()
	v := newViabilityTree(t)
	f := v.store
	f.beaconCfg.GloasForkEpoch = 2
	f.beaconCfg.InitializeForkSchedule()
	f.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, f.beaconCfg)
	f.optimisticStore = optimistic.NewOptimisticStore()
	var err error
	f.eth2Roots, err = lru.New[common.Hash, common.Hash](16)
	require.NoError(t, err)
	f.executionPayloadStatus, err = lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	f.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	v.graph.noEnvelope = make(map[common.Hash]bool)
	v.graph.acceptedPayloads = map[common.Hash]bool{v.justified.Root: true}
	justifiedHash := common.Hash{10}
	v.addForkBoundaryBlock(v.justified.Root, common.Hash{}, 32, &cltypes.Eth1Block{BlockHash: justifiedHash})
	return v, justifiedHash
}

func (v *viabilityTree) addForkBoundaryBlock(root, parent common.Hash, slot uint64, payload *cltypes.Eth1Block) {
	version := v.store.beaconCfg.GetCurrentStateVersion(v.store.computeEpochAtSlot(slot))
	block := cltypes.NewSignedBeaconBlock(v.store.beaconCfg, version)
	block.Block.Slot, block.Block.ParentRoot = slot, parent
	if version < clparams.GloasVersion {
		block.Block.Body.ExecutionPayload.BlockHash = payload.BlockHash
		block.Block.Body.ExecutionPayload.ParentHash = payload.ParentHash
	} else {
		bid := block.Block.Body.SignedExecutionPayloadBid.Message
		bid.BlockHash, bid.ParentBlockHash = payload.BlockHash, payload.ParentHash
	}
	v.graph.blocks[root] = block
	v.graph.headers[root] = block.SignedBeaconBlockHeader().Header
	v.graph.noEnvelope[root] = true
	v.store.applyExecutionHashLocked(block.Block, root, version)
	if root != v.justified.Root {
		v.store.updateChildren(v.graph.headers[parent].Slot, parent, root)
		v.store.unrealizedJustifications.Store(root, v.justified)
	}
}

func (v *viabilityTree) addInlinePayload(t *testing.T, root, parentRoot common.Hash, slot uint64, parentHash common.Hash, malformed bool) *cltypes.Eth1Block {
	t.Helper()
	v.addForkBoundaryBlock(root, parentRoot, slot, &cltypes.Eth1Block{ParentHash: parentHash})
	block := v.graph.blocks[root].Block
	payload := block.Body.ExecutionPayload
	payload.Time = uint64(v.store.ethClock.GetSlotTime(slot).Unix())
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Extra = solid.NewExtraData()
	requestsHash := cltypes.ComputeExecutionRequestHash(block.Body.GetExecutionRequestsList())
	hash, err := payload.ComputeBlockHash(&parentRoot, requestsHash, nil)
	require.NoError(t, err)
	if malformed {
		hash = common.Hash{99}
	}
	payload.BlockHash = hash
	v.store.applyExecutionHashLocked(block, root, block.Version())
	return payload
}

func TestGloasHeadVerdictValidatesAcrossForwardSyncedPayload(t *testing.T) {
	for _, tc := range []struct {
		name            string
		full            bool
		newPayloadFirst bool
		malformed       bool
	}{
		{name: "empty head"},
		{name: "full head", full: true},
		{name: "newPayload validates the full head first", full: true, newPayloadFirst: true},
		{name: "unverified parent link", malformed: true},
		{name: "newPayload with unverified parent link", full: true, newPayloadFirst: true, malformed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			f := v.store
			parentRoot, childRoot, tip := common.Hash{2}, common.Hash{3}, common.Hash{4}
			parent := v.addInlinePayload(t, parentRoot, v.justified.Root, 40, validHash, false)
			f.MarkPayloadStatus(parentRoot, parent.BlockHash, execution_client.PayloadStatusNotValidated)
			f.trackOptimisticPayloadLocked(parentRoot, parent, payloadInBeaconBlock)
			require.NoError(t, f.optimisticStore.AddOptimisticCandidate(parentRoot, v.graph.blocks[parentRoot].Block))

			// Forward sync imports the last inline payload without calling newPayload.
			child := v.addInlinePayload(t, childRoot, parentRoot, 63, parent.BlockHash, tc.malformed)
			payload := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: child.BlockHash}
			v.addForkBoundaryBlock(tip, childRoot, 65, payload)
			head := ForkChoiceNode{Root: tip, PayloadStatus: cltypes.PayloadStatusEmpty}
			if tc.full {
				head.PayloadStatus = cltypes.PayloadStatusFull
				v.graph.noEnvelope[tip] = false
				f.RecordGloasPayloadResult(tip, payload, execution_client.PayloadStatusNotValidated, nil)
			}
			require.True(t, f.IsRootOptimistic(parentRoot))
			if tc.newPayloadFirst {
				status, retained := f.RecordGloasPayloadResult(tip, payload, execution_client.PayloadStatusValidated, nil)
				require.True(t, retained)
				require.EqualValues(t, execution_client.PayloadStatusValidated, status)
				require.Equal(t, tc.malformed, f.IsRootOptimistic(parentRoot), "ancestor status after newPayload, before forkchoiceUpdated")
			}
			require.False(t, f.ApplyGloasHeadVerdict(f.GetHeadExecutionHash(head), true, nil))
			require.Equal(t, tc.malformed, f.IsRootOptimistic(parentRoot))
			require.Equal(t, !tc.malformed, f.payloadValidatedLocked(parentRoot, parent.BlockHash))
			status, ok := f.GetRecentExecutionPayloadStatus(child.BlockHash)
			if tc.full && tc.malformed {
				require.False(t, ok, "the engine confirmed only the tip and the inline payload did not match its hash")
				return
			}
			require.True(t, ok)
			require.EqualValues(t, execution_client.PayloadStatusValidated, status)
		})
	}
}

func TestGloasHeadVerdictVerifiesEachInlineCopy(t *testing.T) {
	for _, tc := range []struct {
		name            string
		optimistic      bool
		newPayloadFirst bool
		lateCopy        bool
	}{
		{name: "both copies from forward sync"},
		{name: "one optimistic copy", optimistic: true},
		{name: "newPayload validates the optimistic copy first", optimistic: true, newPayloadFirst: true},
		{name: "forward sync adds a copy after VALID", lateCopy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			f := v.store
			f.forkGraph = payloadVoteForkGraph{ForkGraph: v.graph, acceptedPayloads: v.graph.acceptedPayloads}
			justified := v.justified.Root
			f.MarkPayloadVerified(justified, validHash)
			first, second, mismatch := common.Hash{1}, common.Hash{2}, common.Hash{3}
			headRead := false
			payload := v.addInlinePayload(t, first, justified, 63, validHash, false)
			if tc.lateCopy {
				require.False(t, f.ApplyGloasHeadVerdict(payload.BlockHash, true, nil))
				require.True(t, v.graph.acceptedPayloads[first])
				tip := common.Hash{4}
				v.addForkBoundaryBlock(tip, first, 65, &cltypes.Eth1Block{ParentHash: payload.BlockHash})
				f.setLatestMessage(0, LatestMessage{Slot: 65, Root: tip})
				head, _, err := f.GetHeadNode()
				require.NoError(t, err)
				require.Equal(t, ForkChoiceNode{Root: tip, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
				require.Equal(t, payload.BlockHash, f.GetHeadExecutionHash(head))
				require.False(t, f.IsHeadOptimistic())

				// Read the published head while forward sync checks the second copy.
				graph := f.forkGraph.(payloadVoteForkGraph)
				graph.onMarkPayloadAccepted = func(root common.Hash) {
					if root == second && !headRead {
						headRead = true
						require.False(t, readOptimismDuringImport(t, f, f.IsHeadOptimistic))
					}
				}
				f.forkGraph = graph
			}
			other := v.addInlinePayload(t, second, justified, 63, validHash, false)
			require.Equal(t, payload.BlockHash, other.BlockHash)
			v.addForkBoundaryBlock(mismatch, justified, 63, &cltypes.Eth1Block{BlockHash: payload.BlockHash, ParentHash: common.Hash{99}})
			if tc.lateCopy {
				require.True(t, headRead, "the head must be read during import")
				require.True(t, v.graph.acceptedPayloads[second])
				require.False(t, f.IsHeadOptimistic(), "a new copy cannot undo validation of the execution hash")
			}

			if tc.optimistic {
				f.MarkPayloadStatus(first, payload.BlockHash, execution_client.PayloadStatusNotValidated)
				f.trackOptimisticPayloadLocked(first, payload, payloadInBeaconBlock)
			}
			if tc.newPayloadFirst {
				f.MarkPayloadVerified(first, payload.BlockHash)
				f.validateOptimisticPayloadChainLocked(payload)
				require.True(t, v.graph.acceptedPayloads[second], "newPayload must also validate the forward-synced copy")
			}
			require.False(t, f.ApplyGloasHeadVerdict(payload.BlockHash, true, nil))
			require.True(t, v.graph.acceptedPayloads[first])
			require.True(t, v.graph.acceptedPayloads[second])
			require.NotContains(t, v.graph.acceptedPayloads, mismatch)
		})
	}
}

func TestForwardSyncImportChecksInlinePayloadHash(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	for _, malformed := range []bool{false, true} {
		root, want := common.Hash{1}, hashCheckedInline
		if malformed {
			root, want = common.Hash{2}, mismatchedInline
		}
		payload := v.addInlinePayload(t, root, v.justified.Root, 40, validHash, malformed)
		entry, ok := v.store.optimisticPayloads.Load(payload.BlockHash)
		require.True(t, ok)
		link := entry.(*optimisticPayload)
		require.Equal(t, want, link.roots[root])
		if malformed {
			require.Nil(t, link.parentHash)
		} else {
			require.NotNil(t, link.parentHash)
			require.Equal(t, payload.ParentHash, *link.parentHash)
		}

		v.store.trackOptimisticPayloadLocked(root, payload, payloadInBeaconBlock)
		v.store.trackInlinePayloadLocked(root, v.graph.blocks[root].Block)
		require.Equal(t, payloadInBeaconBlock, link.roots[root], "a re-import keeps the newPayload source")
	}
}

func TestPreMergeBlockIsNotTrackedAsOptimisticPayload(t *testing.T) {
	v, _ := newForkBoundaryTree(t)
	f := v.store
	block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.BellatrixVersion).Block
	payload := block.Body.ExecutionPayload
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Extra = solid.NewExtraData()
	require.Zero(t, payload.BlockHash)

	f.applyExecutionHashLocked(block, common.Hash{2}, clparams.BellatrixVersion)

	_, tracked := f.optimisticPayloads.Load(common.Hash{})
	require.False(t, tracked)
}

func TestForwardSyncedCopyOfValidPayloadValidatesItsParent(t *testing.T) {
	addParent := func(v *viabilityTree, validHash common.Hash) *cltypes.Eth1Block {
		return v.addInlinePayload(t, common.Hash{2}, v.justified.Root, 40, validHash, false)
	}
	addChild := func(v *viabilityTree, parentHash common.Hash) *cltypes.Eth1Block {
		return v.addInlinePayload(t, common.Hash{3}, common.Hash{2}, 41, parentHash, false)
	}
	other, validHash := newForkBoundaryTree(t)
	childHash := addChild(other, addParent(other, validHash).BlockHash).BlockHash

	v, validHash := newForkBoundaryTree(t)
	f := v.store
	parent := addParent(v, validHash)
	require.False(t, f.ApplyGloasHeadVerdict(childHash, true, nil))
	require.True(t, f.IsRootOptimistic(common.Hash{2}))

	require.Equal(t, childHash, addChild(v, parent.BlockHash).BlockHash)

	require.False(t, f.IsRootOptimistic(common.Hash{2}))
	requireCachedValidPayload(t, f, parent.BlockHash)
}

// A forward-synced copy that does not produce its claimed hash has no parent link. It must not replace the link
// that the rejected payload with this hash already has.
func TestMismatchedCopyKeepsTheParentLinkOfARejectedPayload(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	f := v.store
	parentRoot, rejectedRoot, mismatchedRoot, childRoot := common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
	parent := v.addInlinePayload(t, parentRoot, v.justified.Root, 40, validHash, false)
	rejected := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
	otherParent := common.Hash{77}
	v.addForkBoundaryBlock(mismatchedRoot, v.justified.Root, 41, &cltypes.Eth1Block{BlockHash: rejected.BlockHash, ParentHash: otherParent})
	v.addForkBoundaryBlock(rejectedRoot, parentRoot, 65, rejected)
	f.RecordGloasPayloadResult(rejectedRoot, rejected, execution_client.PayloadStatusInvalidated, nil)
	require.True(t, f.executionHashMarkedInvalid(rejected.BlockHash))
	require.False(t, f.executionHashMarkedInvalid(parent.BlockHash))

	child := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: rejected.BlockHash}
	v.addForkBoundaryBlock(childRoot, rejectedRoot, 66, child)
	f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: validHash})

	require.True(t, f.executionHashMarkedInvalid(parent.BlockHash))
	require.False(t, f.executionHashMarkedInvalid(otherParent))
}

func TestValidHeadWithMismatchedPayloadKeepsItsNamedParentOptimistic(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	f := v.store
	parentRoot, headRoot, correctRoot := common.Hash{2}, common.Hash{3}, common.Hash{4}
	parent := v.addInlinePayload(t, parentRoot, v.justified.Root, 40, validHash, false)
	correct := v.addInlinePayload(t, correctRoot, v.justified.Root, 41, validHash, false)
	v.addForkBoundaryBlock(headRoot, parentRoot, 41, &cltypes.Eth1Block{BlockHash: correct.BlockHash, ParentHash: parent.BlockHash})

	f.OnHeadPayloadValidated(headRoot, correct.BlockHash)

	require.False(t, f.IsRootOptimistic(correctRoot))
	require.True(t, f.IsRootOptimistic(parentRoot))
	require.True(t, f.IsRootOptimistic(headRoot))
}

// The beacon chain is ancestor <- mismatched <- child, and another root holds the correct copy of the hash that
// the mismatched block claims.
func TestMismatchedCopyIsNeverValidated(t *testing.T) {
	ancestorRoot, mismatchedRoot, correctRoot, childRoot := common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
	for _, tc := range []struct {
		name string
		run  func(f *ForkChoiceStore, correctHash common.Hash, importBranch func() *cltypes.Eth1Block)
	}{
		{"the correct copy is validated first", func(f *ForkChoiceStore, correctHash common.Hash, importBranch func() *cltypes.Eth1Block) {
			child := importBranch()
			f.ApplyGloasHeadVerdict(correctHash, true, nil)
			f.OnHeadPayloadValidated(childRoot, child.BlockHash)
		}},
		{"imported after its hash is VALID", func(f *ForkChoiceStore, correctHash common.Hash, importBranch func() *cltypes.Eth1Block) {
			f.ApplyGloasHeadVerdict(correctHash, true, nil)
			child := importBranch()
			f.OnHeadPayloadValidated(childRoot, child.BlockHash)
		}},
		{"block import walks the hashes first", func(f *ForkChoiceStore, _ common.Hash, importBranch func() *cltypes.Eth1Block) {
			child := importBranch()
			f.validateOptimisticPayloadChainLocked(child)
			f.validateAncestorsLocked(childRoot)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			f := v.store
			v.addInlinePayload(t, ancestorRoot, v.justified.Root, 40, validHash, false)
			correct := v.addInlinePayload(t, correctRoot, v.justified.Root, 41, validHash, false)
			importBranch := func() *cltypes.Eth1Block {
				v.addForkBoundaryBlock(mismatchedRoot, ancestorRoot, 41, &cltypes.Eth1Block{BlockHash: correct.BlockHash})
				return v.addInlinePayload(t, childRoot, mismatchedRoot, 42, correct.BlockHash, false)
			}

			tc.run(f, correct.BlockHash, importBranch)

			require.False(t, f.IsRootOptimistic(correctRoot))
			require.True(t, f.IsRootOptimistic(mismatchedRoot))
			require.True(t, f.IsRootOptimistic(ancestorRoot))
		})
	}
}

// The beacon walk drops the execution parent links it passes, so the hash walk has to run before it.
func TestHashWalkReachesTheCorrectCopyBehindAMismatchedBlock(t *testing.T) {
	mismatchedRoot, verifiedRoot, correctRoot, tipRoot := common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, v *viabilityTree, verified *cltypes.Eth1Block)
	}{
		{"forkchoiceUpdated for a Gloas head", func(t *testing.T, v *viabilityTree, verified *cltypes.Eth1Block) {
			v.addForkBoundaryBlock(tipRoot, verifiedRoot, 65, &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: verified.BlockHash})
			v.store.OnHeadPayloadValidated(tipRoot, verified.BlockHash)
			v.store.ApplyGloasHeadVerdict(verified.BlockHash, true, nil)
		}},
		{"newPayload for a Gloas envelope", func(t *testing.T, v *viabilityTree, verified *cltypes.Eth1Block) {
			payload := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: verified.BlockHash}
			v.addForkBoundaryBlock(tipRoot, verifiedRoot, 65, payload)
			v.graph.noEnvelope[tipRoot] = false
			_, retained := v.store.RecordGloasPayloadResult(tipRoot, payload, execution_client.PayloadStatusValidated, nil)
			require.True(t, retained)
		}},
		{"forkchoiceUpdated for a pre-Gloas head", func(t *testing.T, v *viabilityTree, verified *cltypes.Eth1Block) {
			head := v.addInlinePayload(t, tipRoot, verifiedRoot, 42, verified.BlockHash, false)
			v.store.OnHeadPayloadValidated(tipRoot, head.BlockHash)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			f := v.store
			correct := v.addInlinePayload(t, correctRoot, v.justified.Root, 40, validHash, false)
			v.addForkBoundaryBlock(mismatchedRoot, v.justified.Root, 40, &cltypes.Eth1Block{BlockHash: correct.BlockHash, ParentHash: validHash})
			verified := v.addInlinePayload(t, verifiedRoot, mismatchedRoot, 41, correct.BlockHash, false)

			tc.run(t, v, verified)

			require.False(t, f.IsRootOptimistic(correctRoot))
			require.True(t, f.IsRootOptimistic(mismatchedRoot))
		})
	}
}

func TestPruneDropsMismatchRecordsOfPrunedBlocks(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	f := v.store
	root := common.Hash{2}
	v.addInlinePayload(t, root, v.justified.Root, 40, validHash, true)
	require.Contains(t, f.mismatchedInlineRoots, root)
	f.optimisticPayloads.Clear()

	f.pruneOptimisticPayloads()
	require.Contains(t, f.mismatchedInlineRoots, root)

	delete(v.graph.blocks, root)
	f.pruneOptimisticPayloads()
	require.NotContains(t, f.mismatchedInlineRoots, root)
}

// An INVALID verdict does not mark a block of the justified chain. When a later checkpoint
// has an ancestor of that block as its root, only the rejected payload hash cuts the block off.
func TestRejectedPayloadHashCutsOffPreGloasChild(t *testing.T) {
	setup := func(t *testing.T) (*ForkChoiceStore, solid.Checkpoint, common.Hash) {
		v, latestValid := newForkBoundaryTree(t)
		f, root := v.store, common.Hash{2}
		payload := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: latestValid}
		v.addForkBoundaryBlock(root, v.justified.Root, 40, payload)
		f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: root})
		require.True(t, f.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
		require.False(t, f.IsBlockInvalid(root))
		later := solid.Checkpoint{Epoch: 3, Root: v.justified.Root}
		f.justifiedCheckpoint.Store(later)
		return f, later, root
	}

	t.Run("node children", func(t *testing.T) {
		f, justified, root := setup(t)
		children, invalidated := f.getNodeChildren(ForkChoiceNode{Root: justified.Root, PayloadStatus: cltypes.PayloadStatusEmpty})
		require.Empty(t, children)
		require.Equal(t, []ForkChoiceNode{{Root: root, PayloadStatus: cltypes.PayloadStatusPending}}, invalidated)
	})

	t.Run("last published head", func(t *testing.T) {
		f, _, root := setup(t)
		f.selectedHead.Store(nil)
		f.lastPublishedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}})
		require.True(t, readOptimismDuringImport(t, f, f.IsHeadOptimistic))
	})

	t.Run("weight tree", func(t *testing.T) {
		f, justified, _ := setup(t)
		f.gloasWeightTree.ensureTopology(justified.Root)
		require.Empty(t, f.gloasWeightTree.nodes[justified.Root].children)
	})
}

// The justified chain is kept when its hash is rejected, so only the hash shows later that
// get_head refuses the block.
func TestHasImportedDescendantAfterSkipsRejectedPreGloasPayload(t *testing.T) {
	for _, tc := range []struct {
		name       string
		grandchild bool
	}{
		{name: "child of the head root"},
		{name: "grandchild behind a valid child", grandchild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, parentHash := newForkBoundaryTree(t)
			f, parentRoot := v.store, v.justified.Root
			valid, rejected := common.Hash{2}, common.Hash{3}
			if tc.grandchild {
				parentHash = v.addInlinePayload(t, valid, parentRoot, 40, parentHash, false).BlockHash
				parentRoot = valid
			}
			payload := v.addInlinePayload(t, rejected, parentRoot, 41, parentHash, false)
			require.True(t, f.HasImportedDescendantAfter(v.justified.Root, 40))

			f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: rejected})
			require.True(t, f.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
			require.False(t, f.IsBlockInvalid(rejected))
			f.justifiedCheckpoint.Store(v.justified)

			head, _, err := f.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, parentRoot, head.Root)
			require.False(t, f.HasImportedDescendantAfter(v.justified.Root, 40))
		})
	}
}

// get_head refuses a block for its rejected payload hash, so the votes for it must not count for its parent.
func TestGetHeadIgnoresVotesForRejectedPreGloasPayload(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	f := v.store
	parent, sibling, rejected := common.Hash{2}, common.Hash{3}, common.Hash{4}
	parentHash := v.addInlinePayload(t, parent, v.justified.Root, 40, validHash, false).BlockHash
	v.addInlinePayload(t, sibling, v.justified.Root, 40, common.Hash{11}, false)
	payload := v.addInlinePayload(t, rejected, parent, 41, parentHash, false)

	f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: rejected})
	require.True(t, f.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
	require.False(t, f.IsBlockInvalid(rejected))
	f.justifiedCheckpoint.Store(v.justified)

	f.headSet = map[common.Hash]struct{}{sibling: {}, rejected: {}}
	head, _, weights, err := f.selectHeadLocked(v.justified, map[common.Hash]uint64{rejected: 10, sibling: 5}, f.Slot())
	require.NoError(t, err)
	require.Equal(t, sibling, head)
	require.Zero(t, weights[parent])
}

func TestPruneFollowsTheParentLinkOfAnInvalidatedPayload(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	roots := []common.Hash{{1}, {2}, {3}}
	hashes := make([]common.Hash, len(roots))
	parentRoot, parentHash := v.justified.Root, validHash
	for i, root := range roots {
		parentHash = v.addInlinePayload(t, root, parentRoot, uint64(40+i), parentHash, false).BlockHash
		parentRoot, hashes[i] = root, parentHash
	}
	require.True(t, v.store.ApplyGloasHeadVerdict(hashes[1], false, execution_client.ErrInvalidEnvelope))
	for _, root := range roots[:2] {
		delete(v.graph.blocks, root)
	}

	v.store.pruneOptimisticPayloads()

	_, tracked := v.store.optimisticPayloads.Load(hashes[0])
	require.True(t, tracked)
}

func TestPruneDropsForwardSyncedPayloadsOfPrunedBlocks(t *testing.T) {
	v, parentHash := newForkBoundaryTree(t)
	roots := []common.Hash{{1}, {2}, {3}, {4}}
	hashes := make([]common.Hash, len(roots))
	parentRoot := v.justified.Root
	for i, root := range roots {
		parentHash = v.addInlinePayload(t, root, parentRoot, uint64(40+i), parentHash, false).BlockHash
		parentRoot, hashes[i] = root, parentHash
	}
	for _, root := range roots[:3] {
		delete(v.graph.blocks, root)
	}

	v.store.pruneOptimisticPayloads()

	// The retained block names its own hash and its parent hash.
	for i, hash := range hashes {
		_, tracked := v.store.optimisticPayloads.Load(hash)
		require.Equal(t, i >= 2, tracked, "payload %d", i)
	}
}

func TestGloasHeadVerdictReachesThroughPrunedForwardSyncedPayload(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			// Like the production graph, this one marks no status for a pruned root.
			v.store.forkGraph = optimisticTestGraph{
				payloadVoteForkGraph: payloadVoteForkGraph{ForkGraph: v.graph, acceptedPayloads: v.graph.acceptedPayloads},
				cfg:                  v.store.beaconCfg,
				blocks:               v.graph.blocks,
			}
			parentRoot, childRoot := common.Hash{2}, common.Hash{3}
			parent := v.addInlinePayload(t, parentRoot, v.justified.Root, 63, validHash, false)
			child := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
			v.addForkBoundaryBlock(childRoot, parentRoot, 65, child)
			v.store.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusNotValidated, nil)
			delete(v.graph.blocks, parentRoot)
			v.store.pruneOptimisticPayloads()

			if !valid {
				require.True(t, v.store.ApplyGloasHeadVerdict(child.BlockHash, false, &execution_client.InvalidPayloadError{LatestValidHash: validHash}))
				require.True(t, v.store.executionHashMarkedInvalid(parent.BlockHash))
				return
			}
			require.False(t, v.store.ApplyGloasHeadVerdict(child.BlockHash, true, nil))
			requireCachedValidPayload(t, v.store, parent.BlockHash)
		})
	}
}

// Retained blocks name the first and the last payload of the chain, so a verdict on the last one
// still needs the links through the pruned blocks between them.
func TestPruneKeepsParentLinksBetweenNamedPayloads(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			// Like the production graph, this one marks no status for a pruned root.
			v.store.forkGraph = optimisticTestGraph{
				payloadVoteForkGraph: payloadVoteForkGraph{ForkGraph: v.graph, acceptedPayloads: v.graph.acceptedPayloads},
				cfg:                  v.store.beaconCfg,
				blocks:               v.graph.blocks,
			}
			roots := []common.Hash{{1}, {2}, {3}, {4}}
			payloads := make([]*cltypes.Eth1Block, len(roots))
			parentRoot, parentHash := v.justified.Root, validHash
			for i, root := range roots {
				payloads[i] = v.addInlinePayload(t, root, parentRoot, uint64(40+i), parentHash, false)
				parentRoot, parentHash = root, payloads[i].BlockHash
			}
			first, last := payloads[0], payloads[3]
			v.addForkBoundaryBlock(common.Hash{5}, v.justified.Root, 65, &cltypes.Eth1Block{BlockHash: common.Hash{15}, ParentHash: first.BlockHash})
			for _, root := range roots[:3] {
				delete(v.graph.blocks, root)
			}

			v.store.pruneOptimisticPayloads()

			if !valid {
				require.True(t, v.store.ApplyGloasHeadVerdict(last.BlockHash, false, &execution_client.InvalidPayloadError{LatestValidHash: validHash}))
				require.True(t, v.store.executionHashMarkedInvalid(first.BlockHash))
				return
			}
			require.False(t, v.store.ApplyGloasHeadVerdict(last.BlockHash, true, nil))
			requireCachedValidPayload(t, v.store, first.BlockHash)
		})
	}
}

// A payload the engine rejects for a wrong block hash can claim any hash and parent hash,
// so the retained parent links can form a cycle.
func TestGloasHeadVerdictEndsOnParentLinkCycle(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	f := v.store
	first, second, reported, descendant := common.Hash{21}, common.Hash{22}, common.Hash{23}, common.Hash{24}
	for i, link := range []struct{ hash, parent common.Hash }{
		{first, second}, {second, first}, {reported, first}, {descendant, reported},
	} {
		f.trackOptimisticPayloadLocked(common.Hash{byte(i + 2)}, &cltypes.Eth1Block{BlockHash: link.hash, ParentHash: link.parent}, payloadInBeaconBlock)
	}

	done := make(chan bool, 1)
	go func() {
		done <- f.ApplyGloasHeadVerdict(reported, false, &execution_client.InvalidPayloadError{LatestValidHash: validHash})
	}()
	select {
	case discard := <-done:
		require.True(t, discard)
	case <-time.After(2 * time.Second):
		t.Fatal("the walk over the parent links does not end")
	}

	require.True(t, f.executionHashMarkedInvalid(reported))
	require.True(t, f.executionHashMarkedInvalid(descendant))
	require.False(t, f.executionHashMarkedInvalid(first))
	require.False(t, f.executionHashMarkedInvalid(second))
}

func TestKeepNamedChainsEndsOnParentLinkCycle(t *testing.T) {
	link := func(parent common.Hash, roots map[common.Hash]payloadSource) *optimisticPayload {
		return &optimisticPayload{parentHash: &parent, roots: roots}
	}
	forwardSynced := map[common.Hash]payloadSource{{9}: hashCheckedInline}
	// Behind the forward-synced {1} the walk looks for another named link in an unnamed cycle.
	// From {4} it follows a cycle through the named link itself.
	links := map[common.Hash]*optimisticPayload{
		{1}: link(common.Hash{2}, forwardSynced),
		{2}: link(common.Hash{3}, nil),
		{3}: link(common.Hash{2}, nil),
		{4}: link(common.Hash{5}, nil),
		{5}: link(common.Hash{4}, nil),
	}

	done := make(chan struct{})
	go func() {
		keepNamedChains(links, map[common.Hash]struct{}{{1}: {}, {4}: {}})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the walk over the parent links does not end")
	}

	require.ElementsMatch(t, []common.Hash{{2}, {3}}, slices.Collect(maps.Keys(links)))
}

func TestGloasRejectionKeepsJustifiedForwardSyncedCopy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reject func(*testing.T, *ForkChoiceStore, *cltypes.BeaconBlock)
	}{
		{"rejected twin beacon block", func(t *testing.T, f *ForkChoiceStore, twin *cltypes.BeaconBlock) {
			require.NoError(t, f.invalidatePreGloasPayloadLocked(execution_client.ErrInvalidEnvelope, twin))
		}},
		{"head verdict", func(t *testing.T, f *ForkChoiceStore, twin *cltypes.BeaconBlock) {
			require.True(t, f.ApplyGloasHeadVerdict(twin.Body.ExecutionPayload.BlockHash, false, execution_client.ErrInvalidEnvelope))
		}},
	} {
		for _, malformed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/malformed=%t", tc.name, malformed), func(t *testing.T) {
				v, validHash := newForkBoundaryTree(t)
				justified, sibling := common.Hash{2}, common.Hash{3}
				payload := v.addInlinePayload(t, justified, v.justified.Root, 40, validHash, malformed)
				require.Equal(t, payload.BlockHash, v.addInlinePayload(t, sibling, v.justified.Root, 40, validHash, malformed).BlockHash)
				v.store.justifiedCheckpoint.Store(solid.Checkpoint{Root: justified, Epoch: 1})

				tc.reject(t, v.store, v.graph.blocks[sibling].Block)

				require.False(t, v.store.IsBlockInvalid(justified))
				require.True(t, v.store.IsBlockInvalid(sibling))
			})
		}
	}
}

func TestGloasRejectedJustifiedPayloadCutsOffChild(t *testing.T) {
	for _, tc := range []struct {
		name       string
		newPayload bool
		malformed  bool
	}{
		{name: "newPayload", newPayload: true},
		{name: "forward sync"},
		{name: "forward sync, malformed payload", malformed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			f := v.store
			justified, child := v.justified.Root, common.Hash{2}
			delete(v.graph.acceptedPayloads, justified)
			payload := v.addInlinePayload(t, justified, common.Hash{}, 32, validHash, tc.malformed)
			if tc.newPayload {
				f.trackOptimisticPayloadLocked(justified, payload, payloadInBeaconBlock)
			}
			v.addForkBoundaryBlock(child, justified, 65, &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: payload.BlockHash})
			f.setLatestMessage(0, LatestMessage{Slot: 65, Root: child})
			requireHead := func(want common.Hash) {
				t.Helper()
				head, _, err := f.GetHeadNode()
				require.NoError(t, err)
				require.Equal(t, want, head.Root)
				require.True(t, f.IsHeadOptimistic())
			}
			requireHead(child)

			require.True(t, f.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
			requireHead(justified)
			require.Equal(t, tc.newPayload, f.IsBlockInvalid(justified))

			// A recorded INVALID stays in force.
			f.ApplyGloasHeadVerdict(payload.BlockHash, true, nil)
			requireHead(justified)
			require.True(t, f.executionHashMarkedInvalid(payload.BlockHash))
		})
	}
}

func TestLongHeadVerdictKeepsExecutionHashes(t *testing.T) {
	v, parentHash := newForkBoundaryTree(t)
	f := v.store
	var err error
	f.eth2Roots, err = lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	f.executionPayloadStatus, err = lru.New[common.Hash, execution_client.PayloadStatus](2)
	require.NoError(t, err)

	roots := []common.Hash{{1}, {2}, {3}, {4}, {5}}
	hashes := make([]common.Hash, len(roots))
	parentRoot := v.justified.Root
	for i, root := range roots {
		parentHash = v.addInlinePayload(t, root, parentRoot, uint64(40+i), parentHash, false).BlockHash
		parentRoot, hashes[i] = root, parentHash
	}
	justified, head := roots[2], ForkChoiceNode{Root: roots[4], PayloadStatus: cltypes.PayloadStatusEmpty}

	require.False(t, f.ApplyGloasHeadVerdict(hashes[4], true, nil))
	require.False(t, f.eth2Roots.Contains(head.Root))
	require.False(t, f.eth2Roots.Contains(justified))
	require.Equal(t, hashes[4], f.GetHeadExecutionHash(head))
	require.Equal(t, hashes[2], f.GetFinalizedExecutionHash(justified))
	requireCachedValidPayload(t, f, hashes[4])
}

func TestGloasHeadVerdictExcludesForwardSyncedBranch(t *testing.T) {
	for _, tc := range []struct {
		name              string
		rejectParent      bool
		malformedChild    bool
		wantParentInvalid bool
	}{
		{name: "parent", rejectParent: true, wantParentInvalid: true},
		{name: "child", wantParentInvalid: true},
		{name: "malformed child", malformedChild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, validHash := newForkBoundaryTree(t)
			justified := v.justified.Root
			parentRoot, childRoot, tip, sibling := common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
			parent := v.addInlinePayload(t, parentRoot, justified, 40, validHash, false)
			child := v.addInlinePayload(t, childRoot, parentRoot, 63, parent.BlockHash, tc.malformedChild)
			v.addForkBoundaryBlock(tip, childRoot, 65, &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: child.BlockHash})
			v.addForkBoundaryBlock(sibling, justified, 66, &cltypes.Eth1Block{BlockHash: common.Hash{14}, ParentHash: validHash})
			v.store.setLatestMessage(0, LatestMessage{Slot: 65, Root: tip})
			head, _, err := v.store.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, tip, head.Root)

			rejected := child.BlockHash
			if tc.rejectParent {
				rejected = parent.BlockHash
			}
			require.True(t, v.store.ApplyGloasHeadVerdict(rejected, false, &execution_client.InvalidPayloadError{LatestValidHash: validHash}))
			head, _, err = v.store.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, sibling, head.Root)
			require.Equal(t, tc.wantParentInvalid, v.store.IsBlockInvalid(parentRoot))
			require.Equal(t, tc.wantParentInvalid, v.store.executionHashMarkedInvalid(parent.BlockHash))
			require.True(t, v.store.IsBlockInvalid(childRoot))
			require.Zero(t, v.store.gloasWeightTree.GetAttestationScore(ForkChoiceNode{Root: justified, PayloadStatus: cltypes.PayloadStatusPending}))
		})
	}
}

func TestGloasHeadRejectionIgnoresUnverifiedChildLink(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	justified := v.justified.Root
	parentRoot, siblingRoot, childRoot := common.Hash{2}, common.Hash{3}, common.Hash{4}
	parent := v.addInlinePayload(t, parentRoot, justified, 40, validHash, false)
	sibling := v.addInlinePayload(t, siblingRoot, justified, 41, validHash, false)
	require.NotEqual(t, parent.BlockHash, sibling.BlockHash)

	// The unverified child claims the sibling's hash but names a different parent.
	v.addForkBoundaryBlock(childRoot, parentRoot, 42, &cltypes.Eth1Block{
		ParentHash: parent.BlockHash,
		BlockHash:  sibling.BlockHash,
	})

	require.True(t, v.store.ApplyGloasHeadVerdict(parent.BlockHash, false, execution_client.ErrInvalidEnvelope))
	require.True(t, v.store.IsBlockInvalid(parentRoot))
	require.False(t, v.store.executionHashMarkedInvalid(sibling.BlockHash))
	require.False(t, v.store.IsBlockInvalid(siblingRoot))
}

func TestGloasHeadVerdictRejectsInlineBlockAtPruneBoundary(t *testing.T) {
	v, _ := newForkBoundaryTree(t)
	root := common.Hash{2}
	payload := &cltypes.Eth1Block{BlockHash: common.Hash{11}}
	v.addForkBoundaryBlock(root, v.justified.Root, 63, payload)
	v.graph.lowestAvailableSlot = 64
	v.store.pruneOptimisticPayloads()

	require.True(t, v.store.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
	require.True(t, v.store.IsBlockInvalid(root))
}

func TestGloasHeadVerdictKeepsEmptyBlockSharingRejectedInlineHash(t *testing.T) {
	v, validHash := newForkBoundaryTree(t)
	inline, envelope := common.Hash{2}, common.Hash{3}
	payload := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: validHash}
	v.addForkBoundaryBlock(inline, v.justified.Root, 63, payload)
	v.addForkBoundaryBlock(envelope, v.justified.Root, 65, payload)
	v.store.RecordGloasPayloadResult(envelope, payload, execution_client.PayloadStatusNotValidated, nil)

	require.True(t, v.store.ApplyGloasHeadVerdict(payload.BlockHash, false, execution_client.ErrInvalidEnvelope))
	require.True(t, v.store.IsBlockInvalid(inline))
	require.False(t, v.store.IsBlockInvalid(envelope))

	lateCopy := common.Hash{4}
	v.addForkBoundaryBlock(lateCopy, v.justified.Root, 63, payload)
	require.True(t, v.store.IsBlockInvalid(lateCopy))
	require.False(t, v.store.IsBlockInvalid(envelope))
	require.False(t, v.store.IsNodeOptimistic(ForkChoiceNode{Root: envelope, PayloadStatus: cltypes.PayloadStatusFull}))
}

func TestGloasHeadExcludesInvalidPreGloasBranch(t *testing.T) {
	v, latestValid := newForkBoundaryTree(t)
	f, justified := v.store, v.justified.Root
	parentRoot, childRoot := common.Hash{2}, common.Hash{3}
	parent := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: latestValid}
	child := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
	v.addForkBoundaryBlock(parentRoot, justified, 63, parent)
	v.addForkBoundaryBlock(childRoot, parentRoot, 65, child)
	f.trackOptimisticPayloadLocked(parentRoot, parent, payloadInBeaconBlock)
	f.setLatestMessage(0, LatestMessage{Slot: 65, Root: childRoot})
	ancestor := ForkChoiceNode{Root: justified, PayloadStatus: cltypes.PayloadStatusPending}
	requireEmptyHead := func(root common.Hash, wantOptimistic bool) {
		t.Helper()
		head, _, err := f.GetHeadNode()
		require.NoError(t, err)
		require.Equal(t, ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
		require.Equal(t, wantOptimistic, f.IsHeadOptimistic())
	}
	requireEmptyHead(childRoot, true)
	require.EqualValues(t, 32, f.gloasWeightTree.GetAttestationScore(ancestor))

	f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusInvalidated,
		&execution_client.InvalidPayloadError{LatestValidHash: latestValid})
	require.True(t, f.IsBlockInvalid(parentRoot))
	require.True(t, readOptimismDuringImport(t, f, f.IsHeadOptimistic), "the last published EMPTY head builds on the invalid parent")
	requireEmptyHead(justified, true)
	optimistic, matched := f.SelectedHeadOptimism(justified)
	require.True(t, matched)
	require.True(t, optimistic, "Gloas fork choice fell back to a pre-Gloas checkpoint")
	require.Zero(t, f.gloasWeightTree.GetAttestationScore(ancestor), "votes below the invalid block cannot count for its ancestors")

	// A skipped fork slot can leave a pre-Gloas block as the first Gloas checkpoint.
	checkpoint := solid.Checkpoint{Epoch: 2, Root: parentRoot}
	f.unrealizedJustifications.Store(childRoot, checkpoint)
	nodes, _, fallbackOptimistic := f.getFilteredNodeTree(checkpoint, f.Slot())
	require.Empty(t, nodes)
	require.True(t, fallbackOptimistic)

	f.unrealizedJustifications.Store(childRoot, solid.Checkpoint{})
	nodes, _, fallbackOptimistic = f.getFilteredNodeTree(v.justified, f.Slot())
	require.Empty(t, nodes)
	require.False(t, fallbackOptimistic, "the invalid branch also fails the checkpoint rules")

	// The parent becomes a candidate when every child is cut off and its own checkpoint agrees.
	f.unrealizedJustifications.Store(justified, v.justified)
	f.invalidateCachedHead()
	requireEmptyHead(justified, false)

	sibling := common.Hash{4}
	v.addForkBoundaryBlock(sibling, justified, 66, &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: latestValid})
	f.invalidateCachedHead()
	requireEmptyHead(sibling, false)
}

func TestGloasFallbackOptimismRequiresInvalidatingAViableBranch(t *testing.T) {
	for _, tc := range []struct {
		name           string
		childViable    bool
		invalidate     bool
		rejectEnvelope bool
		wantOptimistic bool
	}{
		{name: "checkpoint rules alone"},
		{name: "invalidated branch also fails checkpoint rules", invalidate: true},
		{name: "invalidation cuts off the last viable child", childViable: true, invalidate: true, wantOptimistic: true},
		{name: "rejected envelope with an invalid execution hash", childViable: true, invalidate: true, rejectEnvelope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newViabilityTree(t)
			f, root := v.store, v.justified.Root
			f.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, f.beaconCfg)
			var err error
			f.eth2Roots, err = lru.New[common.Hash, common.Hash](16)
			require.NoError(t, err)
			bid := v.graph.blocks[root].Block.Body.SignedExecutionPayloadBid.Message
			bid.BlockHash = common.Hash{11}
			bid.ParentBlockHash = common.Hash{10}
			f.unrealizedJustifications.Store(root, solid.Checkpoint{})
			v.add(common.Hash{2}, root, 65, true, tc.childViable)
			nodes, _, _ := f.getFilteredNodeTree(v.justified, f.Slot())
			require.Equal(t, tc.childViable, len(nodes) > 0)
			payload := &cltypes.Eth1Block{BlockHash: bid.BlockHash, ParentHash: bid.ParentBlockHash}
			if tc.invalidate {
				f.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, nil)
			}
			if tc.rejectEnvelope {
				f.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)
			}
			require.Equal(t, tc.wantOptimistic, f.IsHeadOptimistic())
			head, _, err := f.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)

			healthyChild := common.Hash{3}
			v.add(healthyChild, root, 66, false, true)
			f.invalidateCachedHead()
			head, _, err = f.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, healthyChild, head.Root)
			require.False(t, f.IsHeadOptimistic())
		})
	}
}

// A descendant on a branch get_head filters out for its justification does not make the head
// lag; the same descendant with a viable justification does. The served head H/EMPTY at slot 64
// has a viable FULL child at slot 65 and an EMPTY child at slot 98.
func TestHasImportedDescendantAfterSkipsNonViableBranches(t *testing.T) {
	for _, tc := range []struct {
		name            string
		viable, lagging bool
	}{
		{name: "non-viable justification", viable: false, lagging: false},
		{name: "viable justification", viable: true, lagging: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newViabilityTree(t)
			store := v.store
			headRoot, fullChild, emptyChild := common.Hash{0xbb}, common.Hash{0xcc}, common.Hash{0xdd}
			v.add(headRoot, v.justified.Root, 64, true, true)
			v.add(fullChild, headRoot, 65, true, true)
			v.add(emptyChild, headRoot, 98, false, tc.viable)
			store.setLatestMessage(0, LatestMessage{Slot: 100, Root: headRoot})

			filtered := store.getFilteredBlockTree(v.justified.Root, v.justified, store.Slot())
			require.Contains(t, filtered, fullChild)
			require.Equal(t, tc.viable, filtered[emptyChild] != nil)
			store.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}})
			require.Equal(t, tc.lagging, store.HasImportedDescendantAfter(headRoot, 64+store.beaconCfg.SlotsPerEpoch))
		})
	}
}

func TestHasImportedDescendantAfterSkipsRejectedEnvelopeBranch(t *testing.T) {
	for _, tc := range []struct {
		name          string
		full          bool
		rejectSibling bool
		wantLag       bool
	}{
		{name: "rejected FULL branch", full: true},
		{name: "EMPTY branch", wantLag: true},
		{name: "valid sibling FULL branch", full: true, rejectSibling: true, wantLag: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newViabilityTree(t)
			headRoot, childRoot, descendantRoot := common.Hash{0xbb}, common.Hash{0xcc}, common.Hash{0xdd}
			v.add(headRoot, v.justified.Root, 64, true, true)
			v.add(childRoot, headRoot, 65, tc.full, true)
			v.add(descendantRoot, childRoot, 98, true, true)
			rejectedRoot := headRoot
			if tc.rejectSibling {
				rejectedRoot = common.Hash{0xee}
				v.add(rejectedRoot, v.justified.Root, 64, true, true)
				siblingBid := v.graph.blocks[rejectedRoot].Block.Body.GetSignedExecutionPayloadBid().Message
				siblingBid.BlockHash = v.graph.blocks[headRoot].Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
			}
			v.store.setLatestMessage(0, LatestMessage{Slot: 100, Root: descendantRoot})
			toleranceSlot := uint64(64) + v.store.beaconCfg.SlotsPerEpoch
			require.True(t, v.store.HasImportedDescendantAfter(headRoot, toleranceSlot))

			v.store.RejectEnvelope(rejectedRoot)

			require.True(t, v.store.IsEnvelopeRejected(rejectedRoot))
			require.False(t, v.store.IsBlockInvalid(rejectedRoot))
			head, _, err := v.store.GetHeadNode()
			require.NoError(t, err)
			if tc.wantLag {
				require.Equal(t, descendantRoot, head.Root)
			} else {
				require.Equal(t, ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
			}
			require.Equal(t, tc.wantLag, v.store.HasImportedDescendantAfter(headRoot, toleranceSlot))
		})
	}
}

// A block whose only viable descendant sits on its invalidated payload is not reachable: get_head
// drops its FULL variant, and its EMPTY variant fails justification as a leaf. The served head
// H/EMPTY at slot 64 has an EMPTY child C at slot 98 with a FULL child D at slot 99.
func TestHasImportedDescendantAfterSkipsABlockViableOnlyThroughAnInvalidatedPayload(t *testing.T) {
	for _, tc := range []struct {
		name               string
		invalid, emptyLeaf bool
		lagging            bool
	}{
		{name: "invalidated payload", invalid: true, lagging: false},
		{name: "invalidated payload, viable EMPTY leaf", invalid: true, emptyLeaf: true, lagging: true},
		{name: "payload not invalidated", lagging: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newViabilityTree(t)
			headRoot, c, d := common.Hash{0xbb}, common.Hash{0xc1}, common.Hash{0xd1}
			v.add(headRoot, v.justified.Root, 64, true, true)
			v.add(c, headRoot, 98, false, tc.emptyLeaf)
			v.add(d, c, 99, true, true)
			if tc.invalid {
				v.graph.invalid = map[common.Hash]bool{c: true}
			}
			v.store.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}})

			require.Equal(t, tc.lagging, v.store.HasImportedDescendantAfter(headRoot, 64+v.store.beaconCfg.SlotsPerEpoch))
		})
	}
}

// When get_head finds no viable node, it falls back to the justified root on EMPTY without having
// chosen EMPTY over FULL. The gate then counts the FULL branch too: here an available FULL child
// with an unavailable payload hides a viable grandchild past the tolerance.
func TestHasImportedDescendantAfterCountsBothVariantsOfAFallbackHead(t *testing.T) {
	v := newViabilityTree(t)
	j := v.justified.Root
	c, g := common.Hash{0xc2}, common.Hash{0xd2}
	v.add(c, j, 33, true, false)
	v.add(g, c, 98, true, true)
	v.graph.noEnvelope = map[common.Hash]bool{c: true}
	require.True(t, v.store.isPayloadAvailable(j))
	require.False(t, v.store.isPayloadAvailable(c))

	head, _, err := v.store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, ForkChoiceNode{Root: j, PayloadStatus: cltypes.PayloadStatusEmpty}, head, "no viable node: the fallback")

	require.True(t, v.store.HasImportedDescendantAfter(j, 32+v.store.beaconCfg.SlotsPerEpoch))
}

// A changed payload decision can rule out the served variant before get_head runs again; until it
// does, the gate counts the children of both variants.
func TestHasImportedDescendantAfterCountsBothVariantsAfterAPayloadDecisionChanges(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	anchorBlock, ok := store.forkGraph.GetBlock(anchorRoot)
	require.True(t, ok)
	anchorBlock.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xe1}
	require.Equal(t, cltypes.PayloadStatusEmpty, store.getParentPayloadStatus(child.Block))
	store.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: anchorRoot, PayloadStatus: cltypes.PayloadStatusFull}})
	require.False(t, store.HasImportedDescendantAfter(anchorRoot, 0))

	store.MarkPayloadStatus(anchorRoot, common.Hash{0xe1}, execution_client.PayloadStatusInvalidated)

	require.True(t, store.HasImportedDescendantAfter(anchorRoot, 0), "the FULL head is ruled out, so its EMPTY child counts")
}

// API requests must be able to read the published head while block import holds the store lock.
func readOptimismDuringImport(t *testing.T, store *ForkChoiceStore, read func() bool) bool {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	result := make(chan bool, 1)
	go func() { result <- read() }()
	select {
	case optimistic := <-result:
		return optimistic
	case <-time.After(lockScopeTimeout):
		t.Fatal("reading head optimism waited for block import")
		return false
	}
}

func TestGloasHeadOptimisticBeforeFirstPublication(t *testing.T) {
	store, _ := newHeadSnapshotTestStore()
	store.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, store.beaconCfg)
	require.True(t, readOptimismDuringImport(t, store, store.IsHeadOptimistic))
	root := store.JustifiedCheckpoint().Root
	require.False(t, readOptimismDuringImport(t, store, func() bool {
		_, ok := store.SelectedHeadOptimism(root)
		return ok
	}))
}

func TestPreGloasHeadOptimismUsesSyncedHead(t *testing.T) {
	store, _ := newHeadSnapshotTestStore()
	store.beaconCfg.GloasForkEpoch = store.beaconCfg.FarFutureEpoch
	store.beaconCfg.InitializeForkSchedule()
	store.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, store.beaconCfg)
	store.optimisticStore = optimistic.NewOptimisticStore()
	store.syncedDataManager = synced_data.NewSyncedDataManager(store.beaconCfg, true)
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.FuluVersion)
	block.Block.Body.ExecutionPayload.BlockHash = common.Hash{1}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(state.New(store.beaconCfg), root))
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(root, block.Block))
	require.True(t, store.IsHeadOptimistic())
	optimistic, ok := store.SelectedHeadOptimism(root)
	require.True(t, ok)
	require.True(t, optimistic)
	store.optimisticStore.ValidateChain(root)
	require.False(t, store.IsHeadOptimistic())
	optimistic, ok = store.SelectedHeadOptimism(root)
	require.True(t, ok)
	require.False(t, optimistic)
}

func TestHeadOptimismAfterParentPayloadValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
	}{
		{"VALID", execution_client.PayloadStatusValidated},
		{"INVALID", execution_client.PayloadStatusInvalidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, parentRoot, child := prepareEmbeddedPtcVoteBlock(t, 0, nil, nil, false, nil)
			graph := store.forkGraph.(*embeddedPtcVoteForkGraph)
			parent := &cltypes.Eth1Block{BlockHash: common.Hash{10}}
			payload := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: parent.BlockHash}
			graph.blocks[parentRoot].Block.Body.SignedExecutionPayloadBid.Message.BlockHash = parent.BlockHash
			bid := child.Block.Body.SignedExecutionPayloadBid.Message
			bid.BlockHash, bid.ParentBlockHash = payload.BlockHash, parent.BlockHash
			store.RecordGloasPayloadResult(parentRoot, parent, execution_client.PayloadStatusNotValidated, nil)
			require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
			root, err := child.Block.HashSSZ()
			require.NoError(t, err)
			graph.envelopes[root] = true
			store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(graph.postState, root))

			head, _, err := store.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, head)
			require.True(t, store.IsHeadOptimistic())

			store.RecordGloasPayloadResult(parentRoot, parent, execution_client.PayloadStatusValidated, nil)
			require.False(t, store.IsRootOptimistic(root))
			require.True(t, readOptimismDuringImport(t, store, store.IsHeadOptimistic), "the FULL head's own payload still has no VALID verdict")
			require.True(t, readOptimismDuringImport(t, store, func() bool {
				optimistic, ok := store.SelectedHeadOptimism(root)
				return ok && optimistic
			}), "the debug response must use the published FULL head while import holds the lock")
			store.RecordGloasPayloadResult(root, payload, tc.status, nil)
			require.Equal(t, tc.status == execution_client.PayloadStatusInvalidated, readOptimismDuringImport(t, store, store.IsHeadOptimistic), "an invalidated FULL head cannot be reported as verified")
			require.False(t, store.IsHeadOptimistic(), "fork choice now selects a node with a validated execution head")
		})
	}
}

func TestGetHeadPublishesTheSelectedNode(t *testing.T) {
	store, _, _ := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, head, store.selectedHead.Load().ForkChoiceNode)
	_, matches := store.SelectedHeadOptimism(common.Hash{0xff})
	require.False(t, matches, "another root cannot use the published variant")
}

// The case behind the stuck head: a child imported on the FULL variant of a parent whose payload
// has no recorded status. get_head stays on the parent, and the gate must see the child.
func TestHasImportedDescendantAfterSeesAChildGetHeadCannotReach(t *testing.T) {
	store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
	require.Equal(t, cltypes.PayloadStatusFull, store.getParentPayloadStatus(child.Block))

	head, headSlot, err := store.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, anchorRoot, head.Root)
	require.Less(t, headSlot, child.Block.Slot)
	require.True(t, store.HasImportedDescendantAfter(head.Root, child.Block.Slot-1))
}

// A head get_head selects has no imported descendant past it, on either payload variant.
func TestHasImportedDescendantAfterIsFalseForTheSelectedHead(t *testing.T) {
	for _, onFull := range []bool{true, false} {
		t.Run(fmt.Sprintf("child on FULL=%t", onFull), func(t *testing.T) {
			store, anchorRoot, child := runEmbeddedPtcVoteBlock(t, clparams.MaxPtcSize, []uint64{42}, []int{0}, false, nil)
			if onFull {
				store.MarkPayloadStatus(anchorRoot, common.Hash{0xe1}, execution_client.PayloadStatusValidated)
			} else {
				anchorBlock, ok := store.forkGraph.GetBlock(anchorRoot)
				require.True(t, ok)
				anchorBlock.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xe1}
			}
			childRoot, err := child.Block.HashSSZ()
			require.NoError(t, err)

			head, headSlot, err := store.GetHeadNode()
			require.NoError(t, err)
			require.Equal(t, common.Hash(childRoot), head.Root)
			require.False(t, store.HasImportedDescendantAfter(head.Root, headSlot))
			require.False(t, store.HasImportedDescendantAfter(head.Root, 0))
		})
	}
}

func newPreGloasStore(t *testing.T) *ForkChoiceStore {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	anchor := state.New(&cfg)
	anchor.SetVersion(clparams.DenebVersion)
	require.NoError(t, anchor.SetSlot(64))
	anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 64})
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(&cfg), graph, nil, nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	return store
}

func TestIsPayloadProcessedHashAndForkGraphVerdicts(t *testing.T) {
	const (
		validated   = execution_client.PayloadStatusValidated
		invalidated = execution_client.PayloadStatusInvalidated
		notValid    = execution_client.PayloadStatusNotValidated
	)
	root, sibling, hash := common.Hash{0xa1}, common.Hash{0xa2}, common.Hash{0xa3}
	for _, test := range []struct {
		name    string
		own     execution_client.PayloadStatus
		sibling execution_client.PayloadStatus
		evicted bool
		want    bool
	}{
		{"own validated", validated, 0, false, true},
		{"own invalidated", invalidated, 0, false, true},
		{"own not validated", notValid, 0, false, false},
		{"not validated, sibling validated", notValid, validated, false, true},
		{"not validated, sibling invalidated", notValid, invalidated, false, true},
		{"own validated, evicted", validated, 0, true, true},
		{"own invalidated, evicted", invalidated, 0, true, true},
		{"own not validated, evicted", notValid, 0, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newPreGloasStore(t)
			store.MarkPayloadStatus(root, hash, test.own)
			if test.sibling != 0 {
				store.MarkPayloadStatus(sibling, hash, test.sibling)
			}
			if test.evicted {
				store.executionPayloadStatus.Purge()
				store.payloadStatusByRoot.Purge()
			}
			require.Equal(t, test.want, store.IsPayloadProcessed(root))
		})
	}
}

func TestSharedValidVerdictSurvivesEth2RootsEviction(t *testing.T) {
	store := newPreGloasStore(t)
	parent, sibling, hash := common.Hash{0xc1}, common.Hash{0xc2}, common.Hash{0xc3}
	store.MarkPayloadStatus(parent, hash, execution_client.PayloadStatusNotValidated)
	for i := range checkpointsPerCache - 1 {
		store.MarkPayloadStatus(common.Hash{0xd0, byte(i), byte(i >> 8)}, common.Hash{0xe0, byte(i), byte(i >> 8)}, execution_client.PayloadStatusNotValidated)
	}
	store.MarkPayloadStatus(sibling, hash, execution_client.PayloadStatusValidated)
	_, mapped := store.eth2Roots.Peek(parent)
	require.False(t, mapped)

	require.True(t, store.IsPayloadProcessed(parent))
}

func TestIsPayloadProcessedByRootInvalidatedHash(t *testing.T) {
	store := newPreGloasStore(t)
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.DenebVersion)
	block.Block.Slot = 10
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, status, err := store.forkGraph.AddChainSegment(block, true)
	require.NoError(t, err)
	require.Equal(t, fork_graph.BelowAnchor, status)

	hash := common.Hash{0xb3}
	store.MarkPayloadStatus(root, hash, execution_client.PayloadStatusNotValidated)
	store.MarkPayloadStatus(common.Hash{0xb2}, hash, execution_client.PayloadStatusInvalidated)
	store.executionPayloadStatus.Purge()
	store.payloadStatusByRoot.Purge()

	require.True(t, store.IsPayloadProcessed(root))
}

func TestSharedValidVerdictSurvivesStatusEviction(t *testing.T) {
	store := newPreGloasStore(t)
	parent, sibling, hash := common.Hash{0xc1}, common.Hash{0xc2}, common.Hash{0xc3}
	store.MarkPayloadStatus(parent, hash, execution_client.PayloadStatusNotValidated)
	store.MarkPayloadStatus(sibling, hash, execution_client.PayloadStatusValidated)
	for i := range checkpointsPerCache {
		store.MarkPayloadStatus(common.Hash{0xd0, byte(i), byte(i >> 8)}, common.Hash{0xe0, byte(i), byte(i >> 8)}, execution_client.PayloadStatusNotValidated)
	}
	_, statusKept := store.executionPayloadStatus.Peek(hash)
	require.False(t, statusKept)

	require.True(t, store.IsPayloadProcessed(parent))
}

func TestStatusLookupsKeepHeadExecutionHash(t *testing.T) {
	store := newPreGloasStore(t)
	root := func(i int) common.Hash { return common.Hash{0xa0, byte(i), byte(i >> 8)} }
	hash := func(i int) common.Hash { return common.Hash{0xb0, byte(i), byte(i >> 8)} }
	// Forward sync records only the execution hash of a block.
	for i := 1; i <= checkpointsPerCache; i++ {
		store.eth2Roots.Add(root(i), hash(i))
	}
	head := checkpointsPerCache
	// The gossip check of the head's child asks for the payload status of each ancestor.
	for i := head; i >= 1; i-- {
		_, seen := store.GetRecentExecutionPayloadStatusByRoot(root(i))
		require.False(t, seen)
	}
	store.MarkPayloadStatus(root(head+1), hash(head+1), execution_client.PayloadStatusValidated)

	require.Equal(t, hash(head), store.GetEth1Hash(root(head)))
}

type retainedBlockGraph struct {
	fork_graph.ForkGraph
	root  common.Hash
	block *cltypes.SignedBeaconBlock
}

func (g retainedBlockGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == g.root {
		return g.block, true
	}
	return g.ForkGraph.GetBlock(root)
}

func TestInvalidatedHashCoversForwardSyncedBlockAfterEth2RootsEviction(t *testing.T) {
	store := newPreGloasStore(t)
	hash := common.Hash{0xb3}
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.DenebVersion)
	block.Block.Slot = 70
	block.Block.Body.ExecutionPayload.BlockHash = hash
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	store.forkGraph = retainedBlockGraph{ForkGraph: store.forkGraph, root: root, block: block}
	// Forward sync records only the execution hash of a block.
	store.eth2Roots.Add(root, hash)
	store.MarkPayloadStatus(common.Hash{0xb2}, hash, execution_client.PayloadStatusInvalidated)
	for i := range checkpointsPerCache {
		store.MarkPayloadStatus(common.Hash{0xd0, byte(i), byte(i >> 8)}, common.Hash{0xe0, byte(i), byte(i >> 8)}, execution_client.PayloadStatusNotValidated)
	}
	_, mapped := store.eth2Roots.Peek(root)
	require.False(t, mapped)

	status, seen := store.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, seen)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}
