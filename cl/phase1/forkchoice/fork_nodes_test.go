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
	"fmt"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/common"
)

type forkNodesTestGraph struct {
	*headSnapshotForkGraph
	missingJustified    map[common.Hash]bool
	missingFinalized    map[common.Hash]bool
	finalizedCheckpoint solid.Checkpoint
	payloadsUndecided   bool
	unavailable         map[common.Hash]bool
	accepted            map[common.Hash]bool
}

func (g *forkNodesTestGraph) HasEnvelope(root common.Hash) bool {
	if root == g.anchorRoot && g.blocks[root] == nil { // the checkpoint anchor has no stored block
		return !g.noEnvelope[root] && !g.IsEnvelopeRejected(root)
	}
	return g.headSnapshotForkGraph.HasEnvelope(root)
}

func (g *forkNodesTestGraph) MarkPayloadUnavailable(root common.Hash) {
	if g.unavailable == nil {
		g.unavailable = make(map[common.Hash]bool)
	}
	g.unavailable[root] = true
}

func (g *forkNodesTestGraph) MarkPayloadAvailable(root common.Hash) {
	delete(g.unavailable, root)
}

func (g *forkNodesTestGraph) IsPayloadUnavailable(root common.Hash) bool {
	return g.unavailable[root] || g.IsEnvelopeRejected(root)
}

func (g *forkNodesTestGraph) GetCurrentJustifiedCheckpoint(root common.Hash) (solid.Checkpoint, bool) {
	if g.missingJustified[root] {
		return solid.Checkpoint{}, false
	}
	return g.headSnapshotForkGraph.GetCurrentJustifiedCheckpoint(root)
}

func (g *forkNodesTestGraph) MarkPayloadAccepted(root common.Hash, verified bool) {
	if g.accepted == nil {
		g.accepted = make(map[common.Hash]bool)
	}
	g.accepted[root] = verified
}

func (g *forkNodesTestGraph) ClearPayloadAccepted(root common.Hash) {
	delete(g.accepted, root)
}

func (g *forkNodesTestGraph) PayloadAccepted(root common.Hash) (bool, bool) {
	if verified, accepted := g.accepted[root]; accepted {
		return verified, true
	}
	if g.payloadsUndecided {
		return false, false
	}
	return g.headSnapshotForkGraph.PayloadAccepted(root)
}

func (g *forkNodesTestGraph) GetFinalizedCheckpoint(root common.Hash) (solid.Checkpoint, bool) {
	if g.missingFinalized[root] {
		return solid.Checkpoint{}, false
	}
	return g.finalizedCheckpoint, true
}

func newForkNodesTestStore(t *testing.T) (*ForkChoiceStore, *forkNodesTestGraph, common.Hash) {
	t.Helper()
	f, baseGraph := newHeadSnapshotTestStore()
	graph := &forkNodesTestGraph{headSnapshotForkGraph: baseGraph}
	f.forkGraph = graph
	var err error
	f.eth2Roots, err = lru.New[common.Hash, common.Hash](4)
	require.NoError(t, err)
	checkpoint := f.JustifiedCheckpoint()
	f.checkpointStates.Store(checkpoint, &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 1,
		balances: []uint64{32}, actives: []byte{1}, slasheds: []byte{0},
	})
	f.setLatestMessage(0, LatestMessage{Slot: 12, Root: checkpoint.Root})
	return f, graph, checkpoint.Root
}

func addForkNodesTestBlock(f *ForkChoiceStore, graph *forkNodesTestGraph, root, parent common.Hash, slot uint64) {
	block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = parent
	graph.headers[root] = block.SignedBeaconBlockHeader().Header
	graph.blocks[root] = block
}

func TestForkNodesSwitchesWeightsAtGloasBoundary(t *testing.T) {
	f, _, root := newForkNodesTestStore(t)
	f.beaconCfg.GloasForkEpoch = 1
	f.beaconCfg.InitializeForkSchedule()
	f.weights = map[common.Hash]uint64{root: 17}
	checkpoint := f.JustifiedCheckpoint()
	f.unrealizedJustifications.Store(root, checkpoint)

	for _, test := range []struct {
		name   string
		slot   uint64
		weight uint64
	}{
		{name: "first Gloas slot", slot: 32, weight: 32},
		{name: "last pre-Gloas slot", slot: 31, weight: 17},
	} {
		t.Run(test.name, func(t *testing.T) {
			f.setTimeWithSlotStartsRun(test.slot * f.beaconCfg.SecondsPerSlot * 1000)

			require.Equal(t, []ForkNode{{
				Slot: 11, BlockRoot: root, Weight: test.weight, Validity: "valid",
			}}, f.ForkNodes())
		})
	}
}

func newPreGloasForkNodesTestStore(t *testing.T) (*ForkChoiceStore, *forkNodesTestGraph) {
	t.Helper()
	f, graph, _ := newForkNodesTestStore(t)
	f.beaconCfg.GloasForkEpoch = f.beaconCfg.FarFutureEpoch
	f.beaconCfg.InitializeForkSchedule()
	f.optimisticStore = optimistic.NewOptimisticStore()
	f.weights = make(map[common.Hash]uint64)
	return f, graph
}

func addPreGloasForkNodesTestBlock(f *ForkChoiceStore, graph *forkNodesTestGraph, slot uint64, root, parent, hash common.Hash) {
	block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = parent
	block.Block.Body.ExecutionPayload.BlockHash = hash
	graph.headers[root] = block.SignedBeaconBlockHeader().Header
	graph.blocks[root] = block
	f.eth2Roots.Add(root, hash)
	if graph.noEnvelope == nil {
		graph.noEnvelope = make(map[common.Hash]bool)
	}
	graph.noEnvelope[root] = true
}

func TestForkNodesPreGloasValidity(t *testing.T) {
	f, graph := newPreGloasForkNodesTestStore(t)
	validRoot, optimisticRoot, invalidRoot, childRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	addPreGloasForkNodesTestBlock(f, graph, 11, validRoot, common.Hash{}, common.Hash{0xe1})
	addPreGloasForkNodesTestBlock(f, graph, 12, optimisticRoot, validRoot, common.Hash{0xe2})
	addPreGloasForkNodesTestBlock(f, graph, 13, invalidRoot, validRoot, common.Hash{0xe3})
	addPreGloasForkNodesTestBlock(f, graph, 14, childRoot, invalidRoot, common.Hash{0xe4})
	for _, root := range []common.Hash{validRoot, optimisticRoot, invalidRoot, childRoot} {
		f.weights[root] = 32
	}
	require.NoError(t, f.optimisticStore.AddOptimisticCandidate(optimisticRoot, graph.blocks[optimisticRoot].Block))
	graph.MarkHeaderAsInvalid(invalidRoot)

	require.Equal(t, []ForkNode{
		{Slot: 11, BlockRoot: validRoot, Weight: 32, Validity: "valid", ExecutionBlock: common.Hash{0xe1}},
		{Slot: 12, BlockRoot: optimisticRoot, ParentRoot: validRoot, Weight: 32, Validity: "optimistic", ExecutionBlock: common.Hash{0xe2}},
		{Slot: 13, BlockRoot: invalidRoot, ParentRoot: validRoot, Weight: 32, Validity: "invalid", ExecutionBlock: common.Hash{0xe3}},
		{Slot: 14, BlockRoot: childRoot, ParentRoot: invalidRoot, Weight: 32, Validity: "invalid", ExecutionBlock: common.Hash{0xe4}},
	}, f.ForkNodes())
}

func TestForkNodesPreGloasOptimisticChildOfInvalidBlock(t *testing.T) {
	for _, pruned := range []bool{false, true} {
		t.Run(fmt.Sprintf("parent pruned %t", pruned), func(t *testing.T) {
			f, graph := newPreGloasForkNodesTestStore(t)
			graph.payloadsUndecided = true
			invalidRoot, childRoot := common.Hash{1}, common.Hash{2}
			addPreGloasForkNodesTestBlock(f, graph, 11, invalidRoot, common.Hash{}, common.Hash{0xe1})
			addPreGloasForkNodesTestBlock(f, graph, 12, childRoot, invalidRoot, common.Hash{0xe2})
			graph.blocks[childRoot].Block.Body.ExecutionPayload.ParentHash = common.Hash{0xe1}
			f.weights[childRoot] = 32
			require.True(t, f.IsRootOptimistic(childRoot))
			f.invalidatedExecutionPayloads.Store(common.Hash{0xe1}, &optimisticPayload{})
			if pruned {
				delete(graph.headers, invalidRoot)
				delete(graph.blocks, invalidRoot)
			}

			require.Equal(t, []ForkNode{
				{Slot: 12, BlockRoot: childRoot, ParentRoot: invalidRoot, Weight: 32, Validity: "invalid", ExecutionBlock: common.Hash{0xe2}},
			}, f.ForkNodes())
		})
	}
}

// OnBlock publishes an INVALID verdict without f.mu, first for the root and then for the hash. This publishes each
// of the two at every block read of ForkNodes.
func TestForkNodesPreGloasInvalidVerdictDuringRead(t *testing.T) {
	root, hash := common.Hash{1}, common.Hash{0xe1}
	validity := func(rootRead, hashRead int) (string, int) {
		f, graph := newPreGloasForkNodesTestStore(t)
		graph.payloadsUndecided = true
		addPreGloasForkNodesTestBlock(f, graph, 11, root, common.Hash{}, hash)
		f.weights[root] = 32
		var err error
		f.payloadStatusByRoot, err = lru.New[common.Hash, execution_client.PayloadStatus](4)
		require.NoError(t, err)
		f.executionPayloadStatus, err = lru.New[common.Hash, execution_client.PayloadStatus](4)
		require.NoError(t, err)
		reads := 0
		graph.onGetBlock = func() {
			reads++
			if reads == rootRead {
				f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
			}
			if reads == hashRead {
				f.executionPayloadStatus.Add(hash, execution_client.PayloadStatusInvalidated)
			}
		}
		nodes := f.ForkNodes()
		require.Len(t, nodes, 1)
		return nodes[0].Validity, reads
	}

	undecided, reads := validity(0, 0)
	require.Equal(t, "optimistic", undecided)
	for rootRead := 1; rootRead <= reads; rootRead++ {
		for hashRead := rootRead; hashRead <= reads+1; hashRead++ {
			got, _ := validity(rootRead, hashRead)
			require.Contains(t, []string{"optimistic", "invalid"}, got, "root verdict at read %d, hash verdict at read %d", rootRead, hashRead)
		}
	}
	decided, _ := validity(1, 1)
	require.Equal(t, "invalid", decided)
}

func TestForkNodesPreGloasInvalidJustifiedChain(t *testing.T) {
	ancestorRoot, justifiedRoot, childRoot, siblingRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	for _, test := range []struct {
		name        string
		invalidHash common.Hash
		setup       func(f *ForkChoiceStore, graph *forkNodesTestGraph)
		want        map[common.Hash]string
	}{
		{name: "valid", want: map[common.Hash]string{ancestorRoot: "valid", childRoot: "valid", siblingRoot: "valid"}},
		{name: "justified block", invalidHash: common.Hash{0xe2}, want: map[common.Hash]string{ancestorRoot: "valid", childRoot: "invalid", siblingRoot: "valid"}},
		{name: "ancestor of the justified block", invalidHash: common.Hash{0xe1}, want: map[common.Hash]string{ancestorRoot: "invalid", childRoot: "invalid", siblingRoot: "invalid"}},
		{
			name: "justified block with an evicted hash", invalidHash: common.Hash{0xe2},
			setup: func(f *ForkChoiceStore, _ *forkNodesTestGraph) { f.eth2Roots.Remove(justifiedRoot) },
			want:  map[common.Hash]string{ancestorRoot: "valid", childRoot: "invalid", siblingRoot: "valid"},
		},
		{
			name: "anchor that is not exported", invalidHash: common.Hash{0xe1},
			setup: func(_ *ForkChoiceStore, graph *forkNodesTestGraph) {
				graph.anchorRoot = ancestorRoot
				delete(graph.blocks, ancestorRoot)
				graph.missingJustified = map[common.Hash]bool{ancestorRoot: true}
				graph.missingFinalized = map[common.Hash]bool{ancestorRoot: true}
			},
			want: map[common.Hash]string{childRoot: "invalid", siblingRoot: "invalid"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph := newPreGloasForkNodesTestStore(t)
			addPreGloasForkNodesTestBlock(f, graph, 11, ancestorRoot, common.Hash{}, common.Hash{0xe1})
			addPreGloasForkNodesTestBlock(f, graph, 12, justifiedRoot, ancestorRoot, common.Hash{0xe2})
			addPreGloasForkNodesTestBlock(f, graph, 13, childRoot, justifiedRoot, common.Hash{0xe3})
			addPreGloasForkNodesTestBlock(f, graph, 14, siblingRoot, ancestorRoot, common.Hash{0xe4})
			f.justifiedCheckpoint.Store(solid.Checkpoint{Root: justifiedRoot})
			for _, leaf := range []common.Hash{childRoot, siblingRoot} {
				f.accountWeights(map[common.Hash]uint64{leaf: 32}, f.weights, nil, justifiedRoot, leaf)
			}
			if test.setup != nil {
				test.setup(f, graph)
			}
			if test.invalidHash != (common.Hash{}) {
				f.invalidatedExecutionPayloads.Store(test.invalidHash, &optimisticPayload{})
			}

			validity := make(map[common.Hash]string)
			for _, node := range f.ForkNodes() {
				validity[node.BlockRoot] = node.Validity
			}
			require.Equal(t, test.want, validity)
		})
	}
}

func TestForkNodesPreGloasInvalidAnchorIsNotExported(t *testing.T) {
	anchorRoot, parentRoot, justifiedRoot, siblingRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	for _, test := range []struct {
		name  string
		setup func(f *ForkChoiceStore, graph *forkNodesTestGraph)
	}{
		{
			name: "invalid parent of the justified block",
			setup: func(f *ForkChoiceStore, _ *forkNodesTestGraph) {
				f.invalidatedExecutionPayloads.Store(common.Hash{0xe2}, &optimisticPayload{})
			},
		},
		{
			name: "pruned parent of the justified block",
			setup: func(_ *ForkChoiceStore, graph *forkNodesTestGraph) {
				delete(graph.headers, parentRoot)
				delete(graph.blocks, parentRoot)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph := newPreGloasForkNodesTestStore(t)
			addPreGloasForkNodesTestBlock(f, graph, 11, anchorRoot, common.Hash{}, common.Hash{0xe1})
			addPreGloasForkNodesTestBlock(f, graph, 12, parentRoot, anchorRoot, common.Hash{0xe2})
			addPreGloasForkNodesTestBlock(f, graph, 13, justifiedRoot, parentRoot, common.Hash{0xe3})
			addPreGloasForkNodesTestBlock(f, graph, 14, siblingRoot, anchorRoot, common.Hash{0xe4})
			graph.anchorRoot = anchorRoot
			delete(graph.blocks, anchorRoot)
			graph.missingJustified = map[common.Hash]bool{anchorRoot: true}
			graph.missingFinalized = map[common.Hash]bool{anchorRoot: true}
			f.justifiedCheckpoint.Store(solid.Checkpoint{Root: justifiedRoot})
			f.accountWeights(map[common.Hash]uint64{siblingRoot: 32}, f.weights, nil, justifiedRoot, siblingRoot)
			f.invalidatedExecutionPayloads.Store(common.Hash{0xe1}, &optimisticPayload{})
			test.setup(f, graph)

			require.Equal(t, []ForkNode{
				{Slot: 14, BlockRoot: siblingRoot, ParentRoot: anchorRoot, Weight: 32, Validity: "invalid", ExecutionBlock: common.Hash{0xe4}},
			}, f.ForkNodes())
		})
	}
}

func TestForkNodesGloasValidity(t *testing.T) {
	for _, test := range []struct {
		name   string
		stored bool // whether the envelope is stored
		status execution_client.PayloadStatus
		err    error
		want   string
	}{
		{name: "no envelope", status: execution_client.PayloadStatusNone, want: "valid"},
		{name: "validated", stored: true, status: execution_client.PayloadStatusValidated, want: "valid"},
		{name: "not validated", stored: true, status: execution_client.PayloadStatusNotValidated, want: "optimistic"},
		{name: "not validated, failed to store", status: execution_client.PayloadStatusNotValidated, want: "optimistic"},
		// Forward sync can store the envelope before the first answer.
		{name: "invalidated after it was stored", stored: true, status: execution_client.PayloadStatusInvalidated, want: "invalid"},
		{name: "invalidated before it was stored", status: execution_client.PayloadStatusInvalidated, want: "invalid"},
		{name: "envelope rejected", status: execution_client.PayloadStatusInvalidated, err: execution_client.ErrInvalidEnvelope, want: "invalid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph, root := newForkNodesTestStore(t)
			graph.payloadsUndecided = true
			childRoot, grandchildRoot, emptyChildRoot := common.Hash{0xbb}, common.Hash{0xcc}, common.Hash{0xdd}
			addForkNodesTestBlock(f, graph, childRoot, root, 12)
			addForkNodesTestBlock(f, graph, grandchildRoot, childRoot, 13)
			addForkNodesTestBlock(f, graph, emptyChildRoot, root, 14)
			f.updateChildren(11, root, childRoot)
			f.updateChildren(11, root, emptyChildRoot)
			f.updateChildren(12, childRoot, grandchildRoot)
			anchorHash, rootHash := common.Hash{1}, common.Hash{2}
			// OnBlock accepts a child on the FULL variant only after the envelope is stored.
			childParentHash, wantChild := anchorHash, "valid"
			if test.stored {
				childParentHash, wantChild = rootHash, test.want
			}
			for blockRoot, hashes := range map[common.Hash][2]common.Hash{
				root:           {anchorHash, rootHash},
				childRoot:      {childParentHash, {3}},
				grandchildRoot: {childParentHash, {4}}, // on the EMPTY variant of child
				emptyChildRoot: {anchorHash, {5}},      // on the EMPTY variant of root
			} {
				bid := graph.blocks[blockRoot].Block.Body.GetSignedExecutionPayloadBid().Message
				bid.ParentBlockHash, bid.BlockHash = hashes[0], hashes[1]
			}
			graph.noEnvelope = map[common.Hash]bool{root: !test.stored, childRoot: true, grandchildRoot: true, emptyChildRoot: true}
			for _, blockRoot := range []common.Hash{childRoot, grandchildRoot, emptyChildRoot} {
				require.NoError(t, f.validateParentPayloadPath(graph.blocks[blockRoot].Block, false))
			}
			if test.status != execution_client.PayloadStatusNone {
				f.RecordGloasPayloadResult(root, &cltypes.Eth1Block{ParentHash: anchorHash, BlockHash: rootHash}, test.status, test.err)
			}

			// The other blocks have no envelope, so they have the validity of the chain they build on.
			require.Equal(t, []ForkNode{
				{Slot: 11, BlockRoot: root, Weight: 32, Validity: test.want, ExecutionBlock: rootHash},
				{Slot: 12, BlockRoot: childRoot, ParentRoot: root, Validity: wantChild, ExecutionBlock: common.Hash{3}},
				{Slot: 13, BlockRoot: grandchildRoot, ParentRoot: childRoot, Validity: wantChild, ExecutionBlock: common.Hash{4}},
				{Slot: 14, BlockRoot: emptyChildRoot, ParentRoot: root, Validity: "valid", ExecutionBlock: common.Hash{5}},
			}, f.ForkNodes())
		})
	}
}

func TestForkNodesGloasInvalidJustifiedChain(t *testing.T) {
	f, graph, justifiedRoot := newForkNodesTestStore(t)
	grandparentRoot, parentRoot, childRoot := common.Hash{0x99}, common.Hash{0xbb}, common.Hash{0xcc}
	addForkNodesTestBlock(f, graph, grandparentRoot, common.Hash{}, 9)
	addForkNodesTestBlock(f, graph, parentRoot, grandparentRoot, 10)
	addForkNodesTestBlock(f, graph, justifiedRoot, parentRoot, 11)
	addForkNodesTestBlock(f, graph, childRoot, justifiedRoot, 12)
	f.updateChildren(11, justifiedRoot, childRoot)
	anchorHash, rejectedHash := common.Hash{1}, common.Hash{2}
	for blockRoot, hashes := range map[common.Hash][2]common.Hash{
		grandparentRoot: {anchorHash, rejectedHash},
		parentRoot:      {rejectedHash, {3}}, // on the FULL variant of grandparent
		justifiedRoot:   {rejectedHash, {4}}, // on the EMPTY variant of parent
		childRoot:       {rejectedHash, {5}}, // on the EMPTY variant of justified
	} {
		bid := graph.blocks[blockRoot].Block.Body.GetSignedExecutionPayloadBid().Message
		bid.ParentBlockHash, bid.BlockHash = hashes[0], hashes[1]
	}
	graph.noEnvelope = map[common.Hash]bool{parentRoot: true, justifiedRoot: true, childRoot: true}
	f.RecordGloasPayloadResult(grandparentRoot, &cltypes.Eth1Block{ParentHash: anchorHash, BlockHash: rejectedHash}, execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)

	require.Equal(t, []ForkNode{
		{Slot: 11, BlockRoot: justifiedRoot, ParentRoot: parentRoot, Weight: 32, Validity: "invalid", ExecutionBlock: common.Hash{4}},
		{Slot: 12, BlockRoot: childRoot, ParentRoot: justifiedRoot, Validity: "invalid", ExecutionBlock: common.Hash{5}},
	}, f.ForkNodes())
}

func TestForkNodesGloasEvictedPayloadResult(t *testing.T) {
	const none, notValidated, invalidated = execution_client.PayloadStatusNone, execution_client.PayloadStatusNotValidated, execution_client.PayloadStatusInvalidated
	for _, test := range []struct {
		name    string
		answers []execution_client.PayloadStatus
		stored  bool
		want    string
	}{
		{name: "not validated", answers: []execution_client.PayloadStatus{notValidated}, stored: true, want: "optimistic"},
		{name: "invalidated after the import", answers: []execution_client.PayloadStatus{notValidated, invalidated}, stored: true, want: "invalid"},
		{name: "invalidated at the first answer", answers: []execution_client.PayloadStatus{invalidated}, want: "invalid"},
		{name: "not validated, failed to store", answers: []execution_client.PayloadStatus{notValidated}, want: "optimistic"},
		{name: "no status for a stored envelope", answers: []execution_client.PayloadStatus{none}, stored: true, want: "valid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph, root := newForkNodesTestStore(t)
			graph.payloadsUndecided = true
			graph.noEnvelope = map[common.Hash]bool{root: !test.stored}
			var err error
			f.verifiedExecutionPayload, err = lru.New[common.Hash, struct{}](1)
			require.NoError(t, err)
			f.verifiedExecutionPayloadHashes, err = f.newVerifiedExecutionPayloadHashes(1)
			require.NoError(t, err)
			bid := graph.blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message
			bid.ParentBlockHash, bid.BlockHash = common.Hash{1}, common.Hash{2}
			for _, answer := range test.answers {
				f.RecordGloasPayloadResult(root, &cltypes.Eth1Block{ParentHash: bid.ParentBlockHash, BlockHash: bid.BlockHash}, answer, nil)
			}
			f.verifiedExecutionPayloadHashes.Remove(root)
			require.Empty(t, f.executionPayloadRoots)

			nodes := f.ForkNodes()
			require.Len(t, nodes, 1)
			require.Equal(t, test.want, nodes[0].Validity)
		})
	}
}

func TestForkNodesPreGloasAnswerWithoutStatus(t *testing.T) {
	f, graph := newPreGloasForkNodesTestStore(t)
	graph.payloadsUndecided = true
	root, hash := common.Hash{1}, common.Hash{0xe1}
	addPreGloasForkNodesTestBlock(f, graph, 11, root, common.Hash{}, hash)
	f.weights[root] = 32
	f.MarkPayloadStatus(root, hash, execution_client.PayloadStatusNone)
	require.True(t, graph.IsPayloadUnavailable(root))

	nodes := f.ForkNodes()
	require.Len(t, nodes, 1)
	require.Equal(t, "optimistic", nodes[0].Validity)
}

func TestForkNodesGloasSameBid(t *testing.T) {
	for _, test := range []struct {
		name       string
		status     execution_client.PayloadStatus
		err        error
		bothStored bool // the second block has an envelope too, without an answer
		want       string
		wantSecond string
	}{
		{name: "validated", status: execution_client.PayloadStatusValidated, want: "valid", wantSecond: "valid"},
		{name: "not validated", status: execution_client.PayloadStatusNotValidated, want: "optimistic", wantSecond: "valid"},
		{name: "not validated, both stored", status: execution_client.PayloadStatusNotValidated, bothStored: true, want: "optimistic", wantSecond: "optimistic"},
		{name: "invalidated", status: execution_client.PayloadStatusInvalidated, want: "invalid", wantSecond: "valid"},
		{name: "envelope rejected", status: execution_client.PayloadStatusInvalidated, err: execution_client.ErrInvalidEnvelope, want: "invalid", wantSecond: "valid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph, root := newForkNodesTestStore(t)
			graph.payloadsUndecided = true
			firstRoot, secondRoot := common.Hash{0xbb}, common.Hash{0xcc}
			graph.noEnvelope = map[common.Hash]bool{root: true, firstRoot: test.status == execution_client.PayloadStatusInvalidated, secondRoot: !test.bothStored}
			anchorHash, rootHash, sharedHash := common.Hash{1}, common.Hash{2}, common.Hash{3}
			bid := graph.blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message
			bid.ParentBlockHash, bid.BlockHash = anchorHash, rootHash
			for _, blockRoot := range []common.Hash{firstRoot, secondRoot} {
				addForkNodesTestBlock(f, graph, blockRoot, root, 12)
				f.updateChildren(11, root, blockRoot)
				bid := graph.blocks[blockRoot].Block.Body.GetSignedExecutionPayloadBid().Message
				bid.ParentBlockHash, bid.BlockHash = anchorHash, sharedHash
			}
			f.RecordGloasPayloadResult(firstRoot, &cltypes.Eth1Block{ParentHash: anchorHash, BlockHash: sharedHash}, test.status, test.err)

			require.ElementsMatch(t, []ForkNode{
				{Slot: 11, BlockRoot: root, Weight: 32, Validity: "valid", ExecutionBlock: rootHash},
				{Slot: 12, BlockRoot: firstRoot, ParentRoot: root, Validity: test.want, ExecutionBlock: sharedHash},
				{Slot: 12, BlockRoot: secondRoot, ParentRoot: root, Validity: test.wantSecond, ExecutionBlock: sharedHash},
			}, f.ForkNodes())
		})
	}
}

// Prune runs without f.mu.
func TestForkNodesPruneDuringRead(t *testing.T) {
	root := common.Hash{1}
	forkNodes := func(pruneRead int) ([]ForkNode, int) {
		f, graph := newPreGloasForkNodesTestStore(t)
		addPreGloasForkNodesTestBlock(f, graph, 11, root, common.Hash{}, common.Hash{0xe1})
		f.weights[root] = 32
		f.eth2Roots.Remove(root)
		f.invalidatedExecutionPayloads.Store(common.Hash{0xe1}, &optimisticPayload{})
		reads := 0
		graph.onGetBlock = func() {
			reads++
			if reads == pruneRead {
				delete(graph.headers, root)
				delete(graph.blocks, root)
			}
		}
		return f.ForkNodes(), reads
	}

	nodes, reads := forkNodes(0)
	require.Len(t, nodes, 1)
	require.Equal(t, "invalid", nodes[0].Validity)
	for pruneRead := 1; pruneRead <= reads; pruneRead++ {
		nodes, _ := forkNodes(pruneRead)
		require.Empty(t, nodes, "prune at read %d", pruneRead)
	}
}

func TestForkNodesGloasAncestorPruneDuringRead(t *testing.T) {
	forkNodes := func(pruneRead int) ([]ForkNode, int) {
		f, graph, justifiedRoot := newForkNodesTestStore(t)
		ancestorRoot := common.Hash{0x99}
		addForkNodesTestBlock(f, graph, ancestorRoot, common.Hash{}, 10)
		addForkNodesTestBlock(f, graph, justifiedRoot, ancestorRoot, 11)
		anchorHash, invalidHash := common.Hash{1}, common.Hash{2}
		for blockRoot, hashes := range map[common.Hash][2]common.Hash{
			ancestorRoot:  {anchorHash, invalidHash},
			justifiedRoot: {anchorHash, {3}}, // on the EMPTY variant of ancestor
		} {
			bid := graph.blocks[blockRoot].Block.Body.GetSignedExecutionPayloadBid().Message
			bid.ParentBlockHash, bid.BlockHash = hashes[0], hashes[1]
		}
		graph.noEnvelope = map[common.Hash]bool{ancestorRoot: true, justifiedRoot: true}
		var err error
		f.verifiedExecutionPayloadHashes, err = lru.New[common.Hash, common.Hash](4)
		require.NoError(t, err)
		payload := &cltypes.Eth1Block{ParentHash: anchorHash, BlockHash: invalidHash}
		f.RecordGloasPayloadResult(ancestorRoot, payload, execution_client.PayloadStatusInvalidated, nil)
		reads := 0
		graph.onGetBlock = func() {
			reads++
			if reads == pruneRead {
				delete(graph.headers, ancestorRoot)
				delete(graph.blocks, ancestorRoot)
			}
		}
		return f.ForkNodes(), reads
	}

	_, reads := forkNodes(0)
	for pruneRead := 0; pruneRead <= reads; pruneRead++ {
		nodes, _ := forkNodes(pruneRead)
		require.Len(t, nodes, 1)
		require.Equal(t, "valid", nodes[0].Validity, "prune at read %d", pruneRead)
	}
}

func TestForkNodesGloasInvalidAnchor(t *testing.T) {
	anchorParentHash, anchorHash := common.Hash{1}, common.Hash{2}
	for _, test := range []struct {
		name        string
		invalidHash common.Hash
		wantEmpty   string // for the child on the EMPTY variant of the anchor
	}{
		{name: "parent payload", invalidHash: anchorParentHash, wantEmpty: "invalid"},
		{name: "own payload", invalidHash: anchorHash, wantEmpty: "valid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph, anchorRoot := newForkNodesTestStore(t)
			emptyChildRoot, fullChildRoot := common.Hash{0xbb}, common.Hash{0xcc}
			for childRoot, hashes := range map[common.Hash][2]common.Hash{emptyChildRoot: {anchorParentHash, {3}}, fullChildRoot: {anchorHash, {4}}} {
				addForkNodesTestBlock(f, graph, childRoot, anchorRoot, 12)
				bid := graph.blocks[childRoot].Block.Body.GetSignedExecutionPayloadBid().Message
				bid.ParentBlockHash, bid.BlockHash = hashes[0], hashes[1]
				f.updateChildren(11, anchorRoot, childRoot)
			}
			graph.noEnvelope = map[common.Hash]bool{emptyChildRoot: true, fullChildRoot: true}
			graph.anchorRoot = anchorRoot
			delete(graph.blocks, anchorRoot)
			f.anchorExecutionPayloadBid = &cltypes.ExecutionPayloadBid{Slot: 11, ParentBlockHash: anchorParentHash, BlockHash: anchorHash}
			f.RecordGloasPayloadResult(anchorRoot, &cltypes.Eth1Block{ParentHash: anchorParentHash, BlockHash: anchorHash}, execution_client.PayloadStatusNotValidated, nil)
			for _, childRoot := range []common.Hash{emptyChildRoot, fullChildRoot} {
				require.NoError(t, f.validateParentPayloadPath(graph.blocks[childRoot].Block, true))
			}
			f.invalidatedExecutionPayloads.Store(test.invalidHash, &optimisticPayload{})

			require.ElementsMatch(t, []ForkNode{
				{Slot: 11, BlockRoot: anchorRoot, Validity: "invalid", ExecutionBlock: anchorHash},
				{Slot: 12, BlockRoot: emptyChildRoot, ParentRoot: anchorRoot, Validity: test.wantEmpty, ExecutionBlock: common.Hash{3}},
				{Slot: 12, BlockRoot: fullChildRoot, ParentRoot: anchorRoot, Validity: "invalid", ExecutionBlock: common.Hash{4}},
			}, f.ForkNodes())
		})
	}
}

func TestForkNodesUsesStoreCheckpointsForAnchor(t *testing.T) {
	f, graph, anchorRoot := newForkNodesTestStore(t)
	graph.anchorRoot = anchorRoot
	viableRoot, missingCheckpointsRoot := common.Hash{0xbb}, common.Hash{0xcc}
	for i, root := range []common.Hash{viableRoot, missingCheckpointsRoot} {
		addForkNodesTestBlock(f, graph, root, anchorRoot, uint64(97+i))
		f.updateChildren(11, anchorRoot, root)
	}
	graph.missingJustified = map[common.Hash]bool{anchorRoot: true, missingCheckpointsRoot: true}
	graph.missingFinalized = map[common.Hash]bool{anchorRoot: true}
	oldCheckpoint := f.JustifiedCheckpoint()
	cs, ok := f.checkpointStates.Load(oldCheckpoint)
	require.True(t, ok)
	justified := solid.Checkpoint{Epoch: 3, Root: anchorRoot}
	finalized := solid.Checkpoint{Epoch: 2, Root: anchorRoot}
	graph.currentJustified = justified
	graph.finalizedCheckpoint = finalized
	f.justifiedCheckpoint.Store(justified)
	f.finalizedCheckpoint.Store(finalized)
	f.checkpointStates.Store(justified, cs)
	f.setTimeWithSlotStartsRun(98 * f.beaconCfg.SecondsPerSlot * 1000)

	want := []ForkNode{
		{Slot: 11, BlockRoot: anchorRoot, JustifiedEpoch: 3, FinalizedEpoch: 2, Weight: 32, Validity: "valid"},
		{Slot: 97, BlockRoot: viableRoot, ParentRoot: anchorRoot, JustifiedEpoch: 3, FinalizedEpoch: 2, Validity: "valid"},
	}
	require.Equal(t, want, f.ForkNodes())

	delete(graph.missingJustified, missingCheckpointsRoot)
	graph.missingFinalized[missingCheckpointsRoot] = true
	require.Equal(t, want, f.ForkNodes())
}

func TestForkNodesDoesNotUseStoreCheckpointsForAncestorAnchor(t *testing.T) {
	f, graph, anchorRoot := newForkNodesTestStore(t)
	graph.anchorRoot = anchorRoot
	f.beaconCfg.GloasForkEpoch = 100
	f.beaconCfg.InitializeForkSchedule()
	f.setTimeWithSlotStartsRun(65 * f.beaconCfg.SecondsPerSlot * 1000)

	justifiedRoot := common.Hash{0xbb}
	addForkNodesTestBlock(f, graph, justifiedRoot, anchorRoot, 64)
	justified := solid.Checkpoint{Epoch: 2, Root: justifiedRoot}
	finalized := solid.Checkpoint{Epoch: 1, Root: anchorRoot}
	graph.currentJustified = justified
	graph.finalizedCheckpoint = finalized
	graph.missingJustified = map[common.Hash]bool{anchorRoot: true}
	graph.missingFinalized = map[common.Hash]bool{anchorRoot: true}
	f.justifiedCheckpoint.Store(justified)
	f.finalizedCheckpoint.Store(finalized)

	orphanRoot := common.Hash{0xcc}
	addForkNodesTestBlock(f, graph, orphanRoot, anchorRoot, 65)
	f.weights = make(map[common.Hash]uint64)
	f.accountWeights(map[common.Hash]uint64{orphanRoot: 32}, f.weights, nil, justifiedRoot, orphanRoot)

	require.Equal(t, []ForkNode{{
		Slot: 65, BlockRoot: orphanRoot, ParentRoot: anchorRoot,
		JustifiedEpoch: 2, FinalizedEpoch: 1, Weight: 32, Validity: "valid",
	}}, f.ForkNodes())
}

func TestForkNodesGloasExportsPreparedWeight(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 4,
		balances: []uint64{32, 16, 8, 4}, actives: []byte{15}, slasheds: []byte{0},
	})
	f.setLatestMessage(1, LatestMessage{Slot: 12, Root: root, PayloadPresent: true})
	f.setLatestMessage(2, LatestMessage{Slot: 11, Root: root})
	executionHash := common.Hash{0xee}
	bid := graph.blocks[root].Block.Body.GetSignedExecutionPayloadBid().Message
	bid.ParentBlockHash, bid.BlockHash = common.Hash{0xff}, executionHash
	f.eth2Roots.Add(root, common.Hash{0xff})
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)

	nodes := []ForkNode{{
		Slot: 11, BlockRoot: root, Weight: 56, Validity: "valid", ExecutionBlock: executionHash,
	}}
	require.Equal(t, nodes, f.ForkNodes())
	require.Empty(t, f.weights)

	f.setLatestMessage(3, LatestMessage{Slot: 12, Root: root})
	require.Equal(t, nodes, f.ForkNodes())

	f.headHash = common.Hash{}
	_, _, err = f.GetHeadNode()
	require.NoError(t, err)
	nodes[0].Weight = 60
	require.Equal(t, nodes, f.ForkNodes())
}

func TestForkNodesGloasRefreshesWeightWhenFilteredTreeBecomesEmpty(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	oldCheckpoint := f.JustifiedCheckpoint()
	f.checkpointStates.Delete(oldCheckpoint)
	justified := solid.Checkpoint{Epoch: 3, Root: root}
	graph.currentJustified = justified
	f.justifiedCheckpoint.Store(justified)
	f.checkpointStates.Store(justified, &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 2,
		balances: []uint64{32, 16}, actives: []byte{3}, slasheds: []byte{0},
	})
	f.unrealizedJustifications.Store(root, solid.Checkpoint{Epoch: 2, Root: root})
	f.setTimeWithSlotStartsRun(4 * f.beaconCfg.SlotsPerEpoch * f.beaconCfg.SecondsPerSlot * 1000)

	_, _, err := f.GetHeadNode()
	require.NoError(t, err)

	f.setLatestMessage(1, LatestMessage{Slot: 12, Root: root})
	f.setTimeWithSlotStartsRun(5 * f.beaconCfg.SlotsPerEpoch * f.beaconCfg.SecondsPerSlot * 1000)
	f.headHash = common.Hash{}

	require.Equal(t, []ForkNode{{
		Slot: 11, BlockRoot: root, JustifiedEpoch: 3, Weight: 48, Validity: "valid",
	}}, f.ForkNodes())
}

func TestForkNodesGloasIncludesProposerBoost(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	rootA, rootB := common.Hash{0xbb}, common.Hash{0xcc}
	for _, childRoot := range []common.Hash{rootA, rootB} {
		addForkNodesTestBlock(f, graph, childRoot, root, 13)
		f.updateChildren(11, root, childRoot)
	}
	f.setTimeWithSlotStartsRun(13 * f.beaconCfg.SecondsPerSlot * 1000)
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 3,
		balances: []uint64{100, 90, 3010}, actives: []byte{7}, slasheds: []byte{0},
		unslashedActiveBalance: 3200,
	})
	f.setLatestMessage(0, LatestMessage{Slot: 13, Root: rootA})
	f.setLatestMessage(1, LatestMessage{Slot: 13, Root: rootB})
	f.proposerBoostRoot.Store(rootB)
	head, _, err := f.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, rootB, head.Root)

	nodes := f.ForkNodes()
	require.Len(t, nodes, 3)
	weights := make(map[common.Hash]uint64, len(nodes))
	for _, node := range nodes {
		weights[node.BlockRoot] = node.Weight
	}
	require.Equal(t, map[common.Hash]uint64{root: 230, rootA: 100, rootB: 130}, weights)
}

func TestForkNodesGloasDoesNotPopulateBoostCache(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	parentRoot := common.Hash{0x99}
	addForkNodesTestBlock(f, graph, parentRoot, common.Hash{}, 9)
	graph.blocks[root].Block.ParentRoot = parentRoot
	graph.headers[root].ParentRoot = parentRoot
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 2,
		balances: []uint64{32, 3168}, actives: []byte{3}, slasheds: []byte{0},
		unslashedActiveBalance: 3200,
	})
	f.proposerBoostRoot.Store(root)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	require.False(t, f.gloasWeightTree.boostKnown)

	require.Equal(t, []ForkNode{{
		Slot: 11, BlockRoot: root, ParentRoot: parentRoot, Weight: 72, Validity: "valid",
	}}, f.ForkNodes())
	require.False(t, f.gloasWeightTree.boostKnown)
}

func TestForkNodesGloasBoostArrivesAfterPreparation(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 2,
		balances: []uint64{32, 3168}, actives: []byte{3}, slasheds: []byte{0},
		unslashedActiveBalance: 3200,
	})
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)

	childRoot := common.Hash{0xbb}
	addForkNodesTestBlock(f, graph, childRoot, root, 13)
	f.updateChildren(11, root, childRoot)
	f.setTimeWithSlotStartsRun(13 * f.beaconCfg.SecondsPerSlot * 1000)
	f.proposerBoostRoot.Store(childRoot)

	require.Equal(t, []ForkNode{{
		Slot: 11, BlockRoot: root, Weight: 72, Validity: "valid",
	}}, f.ForkNodes())
}

func TestForkNodesGloasIgnoresBoostOutsideSubtree(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	commonRoot, parentRoot, boostRoot := common.Hash{0x99}, common.Hash{0xbb}, common.Hash{0xcc}
	for _, node := range []struct {
		root, parent common.Hash
		slot         uint64
	}{
		{root: commonRoot, slot: 9},
		{root: parentRoot, parent: commonRoot, slot: 10},
		{root: boostRoot, parent: parentRoot, slot: 11},
	} {
		addForkNodesTestBlock(f, graph, node.root, node.parent, node.slot)
	}
	graph.blocks[root].Block.ParentRoot = commonRoot
	graph.headers[root].ParentRoot = commonRoot
	f.setTimeWithSlotStartsRun(11 * f.beaconCfg.SecondsPerSlot * 1000)
	balances := make([]uint64, 16)
	for i := range balances {
		balances[i] = 32
		f.setLatestMessage(uint64(i), LatestMessage{Slot: 11, Root: root})
	}
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: len(balances), balances: balances,
		actives: []byte{0xff, 0xff}, slasheds: []byte{0, 0}, unslashedActiveBalance: 512,
	})
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	withoutBoost := f.ForkNodes()
	f.proposerBoostRoot.Store(boostRoot)
	blockReads := 0
	graph.onGetBlock = func() { blockReads++ }

	require.Equal(t, withoutBoost, f.ForkNodes())
	require.LessOrEqual(t, blockReads, 10)
}

func TestForkNodesGloasBoostRequiresBlockAncestry(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	f.checkpointStates.Store(f.JustifiedCheckpoint(), &checkpointState{
		beaconConfig: f.beaconCfg, validatorSetSize: 2,
		balances: []uint64{32, 3168}, actives: []byte{3}, slasheds: []byte{0},
		unslashedActiveBalance: 3200,
	})
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)

	boostRoot := common.Hash{0xbb}
	graph.headers[boostRoot] = &cltypes.BeaconBlockHeader{Slot: 13, ParentRoot: root}
	f.setTimeWithSlotStartsRun(13 * f.beaconCfg.SecondsPerSlot * 1000)
	f.proposerBoostRoot.Store(boostRoot)
	require.False(t, f.isAncestor(
		ForkChoiceNode{Root: boostRoot, PayloadStatus: cltypes.PayloadStatusPending},
		ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending},
	))

	require.Equal(t, []ForkNode{{
		Slot: 11, BlockRoot: root, Weight: 32, Validity: "valid",
	}}, f.ForkNodes())
}

func TestForkNodesGloasRequiresCurrentCheckpointState(t *testing.T) {
	for _, test := range []struct {
		name     string
		addChild bool
		want     []ForkNode
	}{
		{name: "unprepared", want: []ForkNode{{Slot: 11, BlockRoot: common.Hash{0xaa}, Weight: 32, Validity: "valid"}}},
		{name: "missing state"},
		{name: "changed root"},
		{name: "changed epoch"},
		{name: "pruned with invalidated head", addChild: true, want: []ForkNode{
			{Slot: 11, BlockRoot: common.Hash{0xaa}, Weight: 32, Validity: "valid"},
			{Slot: 12, BlockRoot: common.Hash{0xbb}, ParentRoot: common.Hash{0xaa}, Validity: "valid"},
		}},
		{name: "pruned with cached head", addChild: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, graph, root := newForkNodesTestStore(t)
			if test.addChild {
				childRoot := common.Hash{0xbb}
				addForkNodesTestBlock(f, graph, childRoot, root, 12)
				f.updateChildren(11, root, childRoot)
			}
			if test.name != "unprepared" {
				_, _, err := f.GetHeadNode()
				require.NoError(t, err)
			}
			checkpoint := f.JustifiedCheckpoint()
			switch test.name {
			case "missing state":
				f.gloasWeightTree.prepare(checkpoint, nil)
			case "changed root":
				checkpoint.Root = common.Hash{0xbb}
				f.justifiedCheckpoint.Store(checkpoint)
			case "changed epoch":
				checkpoint.Epoch++
				f.justifiedCheckpoint.Store(checkpoint)
			case "pruned with invalidated head":
				f.mu.Lock()
				f.gloasWeightTree.pruneFinalized(11)
				f.headHash = common.Hash{}
				f.mu.Unlock()
			case "pruned with cached head":
				f.mu.Lock()
				f.gloasWeightTree.pruneFinalized(11)
				f.mu.Unlock()
			}

			got := f.ForkNodes()
			if test.want == nil {
				require.Empty(t, got)
			} else {
				require.Equal(t, test.want, got)
			}
		})
	}
}

func TestForkNodesGloasExcludesPreviousJustifiedSubtree(t *testing.T) {
	f, graph, root := newForkNodesTestStore(t)
	childRoot := common.Hash{0xbb}
	addForkNodesTestBlock(f, graph, childRoot, root, 12)
	f.updateChildren(11, root, childRoot)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)

	cs, err := f.getCheckpointState(f.JustifiedCheckpoint())
	require.NoError(t, err)
	checkpoint := solid.Checkpoint{Root: childRoot}
	f.justifiedCheckpoint.Store(checkpoint)
	f.checkpointStates.Store(checkpoint, cs)
	graph.currentJustified = checkpoint
	f.headHash = common.Hash{}
	_, _, err = f.GetHeadNode()
	require.NoError(t, err)

	require.Equal(t, []ForkNode{{
		Slot: 12, BlockRoot: childRoot, ParentRoot: root, Validity: "valid",
	}}, f.ForkNodes())
}
