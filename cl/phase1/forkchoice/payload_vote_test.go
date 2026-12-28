package forkchoice

import (
	"errors"
	"fmt"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/common"
)

type ptcVoteForkGraph struct {
	fork_graph.ForkGraph
	envelopes        map[common.Hash]bool
	blocks           map[common.Hash]*cltypes.SignedBeaconBlock
	acceptedPayloads map[common.Hash]bool
	onHasEnvelope    func()
}

func (g ptcVoteForkGraph) HasEnvelope(root common.Hash) bool {
	if g.onHasEnvelope != nil {
		g.onHasEnvelope()
	}
	return g.envelopes[root]
}

func (g ptcVoteForkGraph) IsBlockInvalid(common.Hash) bool {
	return false
}

func (g ptcVoteForkGraph) IsEnvelopeRejected(common.Hash) bool { return false }

func (g ptcVoteForkGraph) MarkPayloadUnavailable(common.Hash) {}
func (g ptcVoteForkGraph) MarkPayloadAvailable(common.Hash)   {}
func (g ptcVoteForkGraph) IsPayloadUnavailable(common.Hash) bool {
	return false
}
func (g ptcVoteForkGraph) MarkPayloadAccepted(common.Hash, bool) {}
func (g ptcVoteForkGraph) ClearPayloadAccepted(common.Hash)      {}
func (g ptcVoteForkGraph) PayloadAccepted(root common.Hash) (bool, bool) {
	verified, ok := g.acceptedPayloads[root]
	return verified, ok
}

func (g ptcVoteForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	block, ok := g.blocks[root]
	return block, ok
}

func (g ptcVoteForkGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return headerOfBlock(g.blocks, root)
}

func headerOfBlock(blocks map[common.Hash]*cltypes.SignedBeaconBlock, root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	block, ok := blocks[root]
	if !ok || block == nil || block.Block == nil {
		return nil, false
	}
	return &cltypes.BeaconBlockHeader{Slot: block.Block.Slot, ParentRoot: block.Block.ParentRoot}, true
}

type payloadVoteForkGraph struct {
	fork_graph.ForkGraph
	hasEnvelope           bool
	dumpedEnvelope        *common.Hash
	invalidatedRoots      map[common.Hash]bool
	unavailablePayload    *common.Hash
	acceptedPayloads      map[common.Hash]bool
	rejectedEnvelopes     map[common.Hash]bool
	retained              *bool
	onMarkPayloadAccepted func(common.Hash)
}

func (g payloadVoteForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if g.ForkGraph == nil {
		return nil, false
	}
	return g.ForkGraph.GetBlock(root)
}

func (g payloadVoteForkGraph) IsBlockRetained(common.Hash) bool {
	return g.retained == nil || *g.retained
}

func (g payloadVoteForkGraph) WithRetainedBlock(_ common.Hash, fn func(func(common.Hash) bool)) bool {
	if !g.IsBlockRetained(common.Hash{}) {
		return false
	}
	fn(g.IsBlockRetained)
	return true
}

func (payloadVoteForkGraph) RangeRetainedBlocks(func(common.Hash, *cltypes.BeaconBlock)) {}

func (g payloadVoteForkGraph) HasEnvelope(root common.Hash) bool {
	return g.hasEnvelope && !g.IsEnvelopeRejected(root)
}

func (g payloadVoteForkGraph) IsEnvelopeRejected(root common.Hash) bool {
	return g.rejectedEnvelopes[root]
}

func (g payloadVoteForkGraph) RejectEnvelope(root common.Hash) bool {
	if !g.IsBlockRetained(root) {
		return false
	}
	g.rejectedEnvelopes[root] = true
	g.ClearPayloadAccepted(root)
	g.MarkPayloadUnavailable(root)
	return true
}

func (g payloadVoteForkGraph) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	return nil, nil
}

func (g payloadVoteForkGraph) DumpEnvelopeOnDisk(blockRoot common.Hash, _ *cltypes.SignedExecutionPayloadEnvelope) error {
	if g.dumpedEnvelope != nil {
		*g.dumpedEnvelope = blockRoot
	}
	return nil
}

func (g payloadVoteForkGraph) MarkHeaderAsInvalid(blockRoot common.Hash) {
	if g.invalidatedRoots != nil {
		g.invalidatedRoots[blockRoot] = true
	}
}

func (g payloadVoteForkGraph) IsBlockInvalid(blockRoot common.Hash) bool {
	return g.invalidatedRoots[blockRoot]
}

func (g payloadVoteForkGraph) MarkPayloadUnavailable(blockRoot common.Hash) {
	if g.unavailablePayload != nil {
		*g.unavailablePayload = blockRoot
	}
}

func (g payloadVoteForkGraph) MarkPayloadAvailable(blockRoot common.Hash) {
	if g.unavailablePayload != nil && *g.unavailablePayload == blockRoot {
		*g.unavailablePayload = common.Hash{}
	}
}

func (g payloadVoteForkGraph) IsPayloadUnavailable(blockRoot common.Hash) bool {
	return g.unavailablePayload != nil && *g.unavailablePayload == blockRoot
}

func (g payloadVoteForkGraph) MarkPayloadAccepted(blockRoot common.Hash, verified bool) {
	if g.acceptedPayloads != nil {
		g.acceptedPayloads[blockRoot] = verified
	}
	if g.onMarkPayloadAccepted != nil {
		g.onMarkPayloadAccepted(blockRoot)
	}
}

func (g payloadVoteForkGraph) ClearPayloadAccepted(blockRoot common.Hash) {
	delete(g.acceptedPayloads, blockRoot)
}

func (g payloadVoteForkGraph) PayloadAccepted(blockRoot common.Hash) (bool, bool) {
	verified, ok := g.acceptedPayloads[blockRoot]
	return verified, ok
}

func TestGetPTCFromWindow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	s := state2.New(cfg)
	s.SetVersion(clparams.GloasVersion)

	slotsPerEpoch := cfg.SlotsPerEpoch
	slot := 2*slotsPerEpoch + 5
	require.NoError(t, s.SetSlot(slot))

	ptcWindow := solid.NewUint64VectorOfVectors(int(3*slotsPerEpoch), 4)
	windowIndex := slotsPerEpoch + slot%slotsPerEpoch
	vec := ptcWindow.Get(int(windowIndex))
	for i := 0; i < vec.Length(); i++ {
		vec.Set(i, uint64(10+i))
	}
	s.SetPtcWindow(ptcWindow)

	ptc, err := s.GetPTCFromWindow(slot)
	require.NoError(t, err)
	require.Equal(t, []uint64{10, 11, 12, 13}, ptc)

	ptc[0] = 99
	require.Equal(t, uint64(10), ptcWindow.Get(int(windowIndex)).Get(0))
}

func TestGetPTCFromWindowRejectsSlotOutsideWindow(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	s := state2.New(cfg)
	s.SetVersion(clparams.GloasVersion)
	require.NoError(t, s.SetSlot(2*cfg.SlotsPerEpoch+5))
	s.SetPtcWindow(solid.NewUint64VectorOfVectors(int(3*cfg.SlotsPerEpoch), 4))

	_, err := s.GetPTCFromWindow(0)
	require.Error(t, err)
}

func TestGetPTCRejectsPreGloasSlot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 2
	s := state2.New(&cfg)
	s.SetVersion(clparams.GloasVersion)
	require.NoError(t, s.SetSlot(cfg.GloasForkEpoch*cfg.SlotsPerEpoch))
	s.SetPtcWindow(solid.NewUint64VectorOfVectors(int(3*cfg.SlotsPerEpoch), 4))

	_, err := s.GetPTC(cfg.GloasForkEpoch*cfg.SlotsPerEpoch - 1)
	require.ErrorContains(t, err, "pre-Gloas")

	_, err = s.GetPTC(cfg.GloasForkEpoch * cfg.SlotsPerEpoch)
	require.NoError(t, err)
	_, err = s.GetPTC((cfg.GloasForkEpoch + 1) * cfg.SlotsPerEpoch)
	require.NoError(t, err)
}

func TestPtcBoolToVote(t *testing.T) {
	require.Equal(t, int8(1), boolToVote(true))
	require.Equal(t, int8(-1), boolToVote(false))
}

func TestPayloadAttestationVotesReportsPresence(t *testing.T) {
	root := common.HexToHash("0x01")
	f := &ForkChoiceStore{}

	timeliness, dataAvailability, timelinessPresent, dataAvailabilityPresent := f.PayloadAttestationVotes(root)
	require.Equal(t, [clparams.PtcSize]int8{}, timeliness)
	require.Equal(t, [clparams.PtcSize]int8{}, dataAvailability)
	require.False(t, timelinessPresent)
	require.False(t, dataAvailabilityPresent)

	f.payloadTimelinessVote.Store(root, [clparams.PtcSize]int8{})
	_, _, timelinessPresent, dataAvailabilityPresent = f.PayloadAttestationVotes(root)
	require.True(t, timelinessPresent)
	require.False(t, dataAvailabilityPresent)

	f.payloadDataAvailabilityVote.Store(root, [clparams.PtcSize]int8{})
	_, _, timelinessPresent, dataAvailabilityPresent = f.PayloadAttestationVotes(root)
	require.True(t, timelinessPresent)
	require.True(t, dataAvailabilityPresent)

	f.payloadTimelinessVote.Delete(root)
	_, _, timelinessPresent, dataAvailabilityPresent = f.PayloadAttestationVotes(root)
	require.False(t, timelinessPresent)
	require.True(t, dataAvailabilityPresent)
}

func TestPtcPayloadTimelinessVoteCounting(t *testing.T) {
	root := common.HexToHash("0x01")
	f := newPtcVoteTestStore(root)

	for _, tc := range []struct {
		name       string
		trueVotes  int
		falseVotes int
		timely     bool
		want       bool
	}{
		{
			name:   "all unvoted does not reach true majority",
			timely: true,
			want:   false,
		},
		{
			name:   "all unvoted does not reach false majority",
			timely: false,
			want:   false,
		},
		{
			name:       "exactly at true threshold is not majority",
			trueVotes:  ptcVoteThreshold(),
			falseVotes: 0,
			timely:     true,
			want:       false,
		},
		{
			name:      "true votes over threshold reach majority",
			trueVotes: ptcVoteThreshold() + 1,
			timely:    true,
			want:      true,
		},
		{
			name:       "false votes over threshold reach majority",
			falseVotes: ptcVoteThreshold() + 1,
			timely:     false,
			want:       true,
		},
		{
			name:       "mixed votes exactly split do not reach majority",
			trueVotes:  ptcVoteThreshold(),
			falseVotes: ptcVoteThreshold(),
			timely:     true,
			want:       false,
		},
		{
			name:       "mixed votes count only explicit true votes",
			trueVotes:  ptcVoteThreshold() + 1,
			falseVotes: ptcVoteThreshold() - 1,
			timely:     true,
			want:       true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.payloadTimelinessVote.Store(root, ptcVotes(tc.trueVotes, tc.falseVotes))
			require.Equal(t, tc.want, f.payloadTimeliness(root, tc.timely))
		})
	}
}

func TestPtcPayloadDataAvailabilityVoteCounting(t *testing.T) {
	root := common.HexToHash("0x02")
	f := newPtcVoteTestStore(root)

	for _, tc := range []struct {
		name       string
		trueVotes  int
		falseVotes int
		available  bool
		want       bool
	}{
		{
			name:      "all unvoted does not reach available majority",
			available: true,
			want:      false,
		},
		{
			name:      "all unvoted does not reach unavailable majority",
			available: false,
			want:      false,
		},
		{
			name:       "exactly at unavailable threshold is not majority",
			falseVotes: ptcVoteThreshold(),
			available:  false,
			want:       false,
		},
		{
			name:      "available votes over threshold reach majority",
			trueVotes: ptcVoteThreshold() + 1,
			available: true,
			want:      true,
		},
		{
			name:       "unavailable votes over threshold reach majority",
			falseVotes: ptcVoteThreshold() + 1,
			available:  false,
			want:       true,
		},
		{
			name:       "mixed votes exactly split do not reach majority",
			trueVotes:  ptcVoteThreshold(),
			falseVotes: ptcVoteThreshold(),
			available:  false,
			want:       false,
		},
		{
			name:       "mixed votes count only explicit unavailable votes",
			trueVotes:  ptcVoteThreshold() - 1,
			falseVotes: ptcVoteThreshold() + 1,
			available:  false,
			want:       true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.payloadDataAvailabilityVote.Store(root, ptcVotes(tc.trueVotes, tc.falseVotes))
			require.Equal(t, tc.want, f.payloadDataAvailability(root, tc.available))
		})
	}
}

func TestPtcShouldBuildOnFullNoVotesCast(t *testing.T) {
	root := common.HexToHash("0x03")
	f := newPtcVoteTestStore(root)
	head := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}

	require.True(t, f.ShouldBuildOnFull(head, f.Slot()))

	f.payloadDataAvailabilityVote.Store(root, ptcVotes(0, 0))
	require.True(t, f.ShouldBuildOnFull(head, f.Slot()))
}

func TestPtcShouldBuildOnFullWithUnavailableMajority(t *testing.T) {
	root := common.HexToHash("0x04")
	f := newPtcVoteTestStore(root)
	f.payloadDataAvailabilityVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))

	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusFull,
	}, f.Slot()))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusEmpty,
	}, f.Slot()))
}

func TestPtcShouldBuildOnFullWithLatePayloadMajority(t *testing.T) {
	root := common.HexToHash("0x07")
	f := newPtcVoteTestStore(root)
	f.payloadTimelinessVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))

	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusFull,
	}, f.Slot()))
}

func TestPtcShouldBuildOnFullReadsOneVoteSnapshot(t *testing.T) {
	root := common.HexToHash("0x09")
	f := newPtcVoteTestStore(root)
	head := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}
	threshold := ptcVoteThreshold()
	f.payloadTimelinessVote.Store(root, ptcVotes(0, threshold+1))
	availability := ptcVotes(0, threshold)
	availability[threshold] = 1
	f.payloadDataAvailabilityVote.Store(root, availability)
	require.False(t, f.ShouldBuildOnFull(head, f.Slot()))

	// Replacing this vote switches the EMPTY reason from lateness to unavailable data.
	// Combining old availability with new timeliness must not allow FULL.
	replaceVote := func() {
		f.applyPayloadAttestationVotes([]int{threshold}, &cltypes.PayloadAttestationData{
			PayloadPresent:    true,
			BlobDataAvailable: false,
		}, root)
	}
	graph := f.forkGraph.(ptcVoteForkGraph)
	lockedReads := make([]bool, 0, 2)
	graph.onHasEnvelope = func() {
		// Each vote-array read reaches this callback. TryLock detects an unprotected
		// read without blocking when the reader correctly holds the mutex.
		acquired := f.ptcVoteMu.TryLock()
		lockedReads = append(lockedReads, !acquired)
		if acquired {
			f.ptcVoteMu.Unlock()
			replaceVote()
		}
	}
	f.forkGraph = graph

	buildOnFull := f.ShouldBuildOnFull(head, f.Slot())

	require.Equal(t, []bool{true, true}, lockedReads, "both vote reads must exclude concurrent updates")
	require.False(t, buildOnFull, "both complete vote snapshots require EMPTY")
	graph.onHasEnvelope = nil
	f.forkGraph = graph
	replaceVote()
	require.False(t, f.ShouldBuildOnFull(head, f.Slot()))
}

func TestPtcShouldBuildOnFullIgnoresVotesBeforePreviousSlot(t *testing.T) {
	root := common.HexToHash("0x05")
	f := newPtcVoteTestStore(root)
	f.setTimeWithSlotStartsRun(2 * f.beaconCfg.SecondsPerSlot * 1000)
	f.payloadDataAvailabilityVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))
	f.payloadTimelinessVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))

	require.True(t, f.ShouldBuildOnFull(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusFull,
	}, f.Slot()))
}

func TestShouldBuildOnFullUsesExplicitTargetSlot(t *testing.T) {
	root := common.HexToHash("0x08")
	f := newPtcVoteTestStore(root)
	f.forkGraph.(ptcVoteForkGraph).blocks[root].Block.Slot = 10
	f.payloadDataAvailabilityVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))
	f.payloadTimelinessVote.Store(root, ptcVotes(0, ptcVoteThreshold()+1))

	require.True(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, 12))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, 12))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending}, 12))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}, 11))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, 11))
	require.False(t, f.ShouldBuildOnFull(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending}, 11))
}

func TestPtcIsPreviousSlotPayloadDecision(t *testing.T) {
	root := common.HexToHash("0x06")
	f := newPtcVoteTestStore(root)

	require.True(t, f.isPreviousSlotPayloadDecision(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusFull,
	}, 1))
	require.True(t, f.isPreviousSlotPayloadDecision(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusEmpty,
	}, 1))
	require.False(t, f.isPreviousSlotPayloadDecision(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusPending,
	}, 1))

	require.False(t, f.isPreviousSlotPayloadDecision(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusFull,
	}, 2))
}

func TestGloasForkChoiceUsesPersistedPayload(t *testing.T) {
	root := common.HexToHash("0x1234")

	tests := []struct {
		name          string
		hasEnvelope   bool
		verified      bool
		optimistic    bool
		wantFullChild bool
	}{
		{
			name:          "envelope present without EL status remains EMPTY only",
			hasEnvelope:   true,
			verified:      false,
			wantFullChild: false,
		},
		{
			name:          "optimistic EL status produces FULL child",
			hasEnvelope:   true,
			optimistic:    true,
			wantFullChild: true,
		},
		{
			name:          "envelope present and verified produces FULL child",
			hasEnvelope:   true,
			verified:      true,
			wantFullChild: true,
		},
		{
			name:          "no envelope means EMPTY only",
			hasEnvelope:   false,
			verified:      false,
			wantFullChild: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, tt.hasEnvelope, tt.verified)
			if tt.optimistic {
				f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusNotValidated)
			}

			children, _ := f.getNodeChildren(ForkChoiceNode{
				Root:          root,
				PayloadStatus: cltypes.PayloadStatusPending,
			})
			require.Equal(t, tt.wantFullChild, hasPayloadStatus(children, cltypes.PayloadStatusFull))
			require.True(t, hasPayloadStatus(children, cltypes.PayloadStatusEmpty))

			require.Equal(t, tt.wantFullChild, f.ShouldExtendPayload(root))
			require.Equal(t, tt.wantFullChild, f.payloadTimeliness(root, true))
			require.Equal(t, tt.wantFullChild, f.payloadDataAvailability(root, true))
		})
	}
}

func TestGetNodeChildrenUsesAllStoreBlocks(t *testing.T) {
	parentRoot := common.HexToHash("0x1234")
	childRoot := common.HexToHash("0x5678")
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.ParentRoot = parentRoot
	f := &ForkChoiceStore{
		forkGraph: ptcVoteForkGraph{blocks: map[common.Hash]*cltypes.SignedBeaconBlock{childRoot: child}},
	}
	f.updateChildren(0, parentRoot, childRoot)

	children, _ := f.getNodeChildren(ForkChoiceNode{Root: parentRoot, PayloadStatus: cltypes.PayloadStatusEmpty})
	require.Equal(t, []ForkChoiceNode{{Root: childRoot, PayloadStatus: cltypes.PayloadStatusPending}}, children)
}

func TestIsPayloadVerifiedStrictSemantics(t *testing.T) {
	root := common.HexToHash("0x5678")

	t.Run("envelope on disk but not EL-verified", func(t *testing.T) {
		f := newPayloadVoteTestStore(t, root, true, false)
		require.False(t, f.IsPayloadVerified(root))
	})

	t.Run("missing envelope is locally unavailable in both vote directions", func(t *testing.T) {
		f := newPayloadVoteTestStore(t, root, false, false)
		require.False(t, f.payloadTimeliness(root, true))
		require.True(t, f.payloadTimeliness(root, false))
		require.False(t, f.payloadDataAvailability(root, true))
		require.True(t, f.payloadDataAvailability(root, false))
	})

	t.Run("EL-verified and envelope present", func(t *testing.T) {
		f := newPayloadVoteTestStore(t, root, true, true)
		require.True(t, f.IsPayloadVerified(root))
	})

	t.Run("EL-verified before envelope publication", func(t *testing.T) {
		f := newPayloadVoteTestStore(t, root, false, false)
		f.MarkPayloadVerified(root, common.HexToHash("0xabcd"))
		require.False(t, f.HasEnvelope(root))
		require.False(t, f.IsPayloadVerified(root))
	})

	t.Run("mark verified", func(t *testing.T) {
		f := newPayloadVoteTestStore(t, root, true, false)
		execHash := common.HexToHash("0xabcd")
		f.MarkPayloadVerified(root, execHash)
		require.True(t, f.IsPayloadVerified(root))

		status, ok := f.GetRecentExecutionPayloadStatusByRoot(root)
		require.True(t, ok)
		require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusValidated), status)
	})

	t.Run("nil cache returns false", func(t *testing.T) {
		f := &ForkChoiceStore{}
		require.False(t, f.IsPayloadVerified(root))
	})
}

func TestMarkPayloadInvalidRecordsELRejection(t *testing.T) {
	root := common.HexToHash("0x5678")
	execHash := common.HexToHash("0xabcd")
	invalidatedRoots := map[common.Hash]bool{}

	f := newPayloadVoteTestStore(t, root, true, true)
	f.forkGraph = payloadVoteForkGraph{
		hasEnvelope:      true,
		invalidatedRoots: invalidatedRoots,
	}
	f.MarkPayloadInvalid(root, execHash)

	require.False(t, f.IsPayloadVerified(root))
	children, _ := f.getNodeChildren(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending})
	require.False(t, hasPayloadStatus(children, cltypes.PayloadStatusFull))
	status, ok := f.GetRecentExecutionPayloadStatus(execHash)
	require.True(t, ok)
	require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusInvalidated), status)
	status, ok = f.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, ok)
	require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusInvalidated), status)
	require.True(t, invalidatedRoots[root])
}

func TestPayloadValidationResultAfterPruneDoesNotRestoreStatus(t *testing.T) {
	root := common.HexToHash("0x5678")
	retained := false
	accepted := map[common.Hash]bool{}
	f := newPayloadVoteTestStore(t, root, true, false)
	f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, retained: &retained, acceptedPayloads: accepted}
	envelope := &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, Payload: &cltypes.Eth1Block{BlockHash: common.HexToHash("0xabcd")}}

	err := f.applyPayloadValidationResultLocked(execution_client.PayloadStatusValidated, nil, envelope)
	require.ErrorIs(t, err, ErrIgnore)
	require.Empty(t, accepted)
	_, ok := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, ok)
}

func TestInvalidPayloadRemainsUnavailableAfterRootStatusEviction(t *testing.T) {
	root := common.HexToHash("0x5678")
	invalidatedRoots := map[common.Hash]bool{}
	f := newPayloadVoteTestStore(t, root, true, false)
	f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, invalidatedRoots: invalidatedRoots}
	statusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
	require.NoError(t, err)
	f.payloadStatusByRoot = statusByRoot

	f.MarkPayloadInvalid(root, common.HexToHash("0xabcd"))
	f.payloadStatusByRoot.Add(common.HexToHash("0x9999"), execution_client.PayloadStatusValidated)
	_, cached := f.payloadStatusByRoot.Get(root)
	require.False(t, cached)
	status, found := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, found)
	require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusInvalidated), status)
	require.True(t, invalidatedRoots[root])

	require.False(t, f.isPayloadAvailable(root))
	require.False(t, f.IsPayloadVerified(root))
}

func TestInvalidPayloadVerdictSurvivesLRUEvictionForNotRetainedBlock(t *testing.T) {
	root := common.HexToHash("0x5678")
	retained := true
	f := newPayloadVoteTestStore(t, root, false, false)
	f.forkGraph = payloadVoteForkGraph{invalidatedRoots: map[common.Hash]bool{}, retained: &retained}

	var err error
	f.verifiedExecutionPayloadHashes, err = lru.New[common.Hash, common.Hash](16)
	require.NoError(t, err)
	f.MarkPayloadInvalid(root, common.HexToHash("0xabcd"))
	f.eth2Roots.Purge()
	f.executionPayloadStatus.Purge()
	f.payloadStatusByRoot.Purge()
	retained = false

	status, found := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, found)
	require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusInvalidated), status)
}

func TestConsensusInvalidNotRetainedBlockHasNoPayloadVerdict(t *testing.T) {
	root := common.HexToHash("0x5678")
	retained := false
	f := newPayloadVoteTestStore(t, root, false, false)
	f.forkGraph = payloadVoteForkGraph{invalidatedRoots: map[common.Hash]bool{root: true}, retained: &retained}

	_, found := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, found)
}

func TestPayloadAvailabilityByEngineStatus(t *testing.T) {
	root := common.HexToHash("0x5678")
	for _, test := range []struct {
		name   string
		status execution_client.PayloadStatus
		want   bool
	}{
		{name: "engine error", status: execution_client.PayloadStatusNone},
		{name: "optimistic", status: execution_client.PayloadStatusNotValidated, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, true, false)
			f.payloadStatusByRoot.Add(root, test.status)

			require.Equal(t, test.want, f.isPayloadAvailable(root))
			require.False(t, f.IsPayloadVerified(root))
		})
	}
}

func TestValidateParentPayloadPathUsesValidationAvailability(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	parentRoot := common.HexToHash("0x5678")
	executionHash := common.HexToHash("0xabcd")
	parent := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	parent.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{BlockHash: executionHash}}
	child := cltypes.NewBeaconBlock(cfg, clparams.GloasVersion)
	child.ParentRoot = parentRoot
	child.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: executionHash}}

	for _, test := range []struct {
		name       string
		status     execution_client.PayloadStatus
		withStatus bool
		wantErr    bool
	}{
		{name: "engine error", status: execution_client.PayloadStatusNone, withStatus: true, wantErr: true},
		{name: "optimistic", status: execution_client.PayloadStatusNotValidated, withStatus: true},
		{name: "status absent", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, parentRoot, true, false)
			f.forkGraph = ptcVoteForkGraph{
				envelopes: map[common.Hash]bool{parentRoot: true},
				blocks:    map[common.Hash]*cltypes.SignedBeaconBlock{parentRoot: parent},
			}
			if test.withStatus {
				f.payloadStatusByRoot.Add(parentRoot, test.status)
			}

			err := f.validateParentPayloadPath(child, true)
			if test.wantErr {
				require.ErrorIs(t, err, ErrParentEnvelopePending)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateParentPayloadPathWithTerminalParent(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	parentRoot := common.Hash{1}
	executionHash := common.Hash{2}
	previousExecutionHash := common.Hash{3}
	parent := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	parent.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		BlockHash:       executionHash,
		ParentBlockHash: previousExecutionHash,
	}}

	for _, test := range []struct {
		name     string
		full     bool
		rejected bool
		invalid  bool
	}{
		{name: "rejected FULL", full: true, rejected: true},
		{name: "rejected EMPTY", rejected: true},
		{name: "invalid FULL", full: true, invalid: true},
		{name: "invalid EMPTY", invalid: true},
		{name: "missing FULL", full: true},
	} {
		for _, requireEngineAcceptance := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/requireEngineAcceptance=%t", test.name, requireEngineAcceptance), func(t *testing.T) {
				f := newPayloadVoteTestStore(t, parentRoot, false, false)
				f.forkGraph = payloadVoteForkGraph{
					ForkGraph:         ptcVoteForkGraph{blocks: map[common.Hash]*cltypes.SignedBeaconBlock{parentRoot: parent}},
					rejectedEnvelopes: map[common.Hash]bool{parentRoot: test.rejected},
					invalidatedRoots:  map[common.Hash]bool{},
				}
				if test.invalid {
					f.forkGraph.MarkHeaderAsInvalid(parentRoot)
				} else {
					f.executionPayloadStatus.Add(executionHash, execution_client.PayloadStatusValidated)
				}
				child := cltypes.NewBeaconBlock(cfg, clparams.GloasVersion)
				child.ParentRoot = parentRoot
				parentHash := previousExecutionHash
				if test.full {
					parentHash = executionHash
				}
				child.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: parentHash}}

				err := f.validateParentPayloadPath(child, requireEngineAcceptance)
				switch {
				case !test.full:
					require.NoError(t, err)
				case test.rejected || test.invalid:
					require.Error(t, err)
					require.NotErrorIs(t, err, ErrParentEnvelopePending)
				default:
					require.ErrorIs(t, err, ErrParentEnvelopePending)
				}
			})
		}
	}
}

func TestParentPayloadStatusFromBidsRejectsIncompleteBlocks(t *testing.T) {
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(nil, &cltypes.BeaconBlock{}))
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(&cltypes.SignedBeaconBlock{}, &cltypes.BeaconBlock{}))
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion), nil))
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent.Block.Body = nil
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(parent, &cltypes.BeaconBlock{}))
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.Body = nil
	require.Equal(t, cltypes.PayloadStatusEmpty, ParentPayloadStatusFromBids(cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion), child.Block))
}

func TestParentPayloadStatusFromBidsDoesNotAllocate(t *testing.T) {
	const childSlot uint64 = 1024
	parentBlockHash := common.Hash{0x01}

	for _, test := range []struct {
		name                 string
		childParentBlockHash common.Hash
		want                 cltypes.PayloadStatus
	}{
		{name: "full", childParentBlockHash: parentBlockHash, want: cltypes.PayloadStatusFull},
		{name: "empty", childParentBlockHash: common.Hash{0x02}, want: cltypes.PayloadStatusEmpty},
	} {
		t.Run(test.name, func(t *testing.T) {
			parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
			parent.Block.Slot = childSlot - 1
			parent.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = parentBlockHash

			child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
			child.Block.Slot = childSlot
			child.Block.ParentRoot = common.Hash{0x03}
			child.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = test.childParentBlockHash

			var got cltypes.PayloadStatus
			allocations := testing.AllocsPerRun(1000, func() {
				got = ParentPayloadStatusFromBids(parent, child.Block)
			})

			require.Equal(t, test.want, got)
			require.Zero(t, allocations)
		})
	}
}

func TestApplyPayloadValidationResultRecordsRootAvailability(t *testing.T) {
	root := common.HexToHash("0x5678")
	f := newPayloadVoteTestStore(t, root, true, false)
	f.payloadStatusByRoot.Resize(1)
	f.headHash = root
	f.headPayloadStatus = cltypes.PayloadStatusFull
	envelope := &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, Payload: &cltypes.Eth1Block{BlockHash: common.HexToHash("0xabcd")}}

	err := f.applyPayloadValidationResultLocked(execution_client.PayloadStatusNone, errors.New("engine unavailable"), envelope)
	require.ErrorIs(t, err, ErrNewPayloadNoStatus)
	_, found := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, found)
	require.False(t, f.isPayloadAvailable(root))
	require.Equal(t, root, f.headHash)
	require.Equal(t, cltypes.PayloadStatusFull, f.headPayloadStatus)

	require.NoError(t, f.applyPayloadValidationResultLocked(execution_client.PayloadStatusNotValidated, nil, envelope))
	status, found := f.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
	f.payloadStatusByRoot.Add(common.HexToHash("0x9999"), execution_client.PayloadStatusValidated)
	require.True(t, f.isPayloadAvailable(root))
	require.Equal(t, common.Hash{}, f.headHash)
	require.Equal(t, cltypes.PayloadStatusPending, f.headPayloadStatus)
}

func TestPayloadStatusTransitionsUpdateDurableAvailability(t *testing.T) {
	root := common.HexToHash("0x5678")
	execHash := common.HexToHash("0xabcd")
	for _, test := range []struct {
		name      string
		initial   execution_client.PayloadStatus
		next      execution_client.PayloadStatus
		available bool
		verified  bool
		changed   bool
		effective execution_client.PayloadStatus
	}{
		{name: "none to optimistic", initial: execution_client.PayloadStatusNone, next: execution_client.PayloadStatusNotValidated, available: true, changed: true, effective: execution_client.PayloadStatusNotValidated},
		{name: "none to validated", initial: execution_client.PayloadStatusNone, next: execution_client.PayloadStatusValidated, available: true, verified: true, changed: true, effective: execution_client.PayloadStatusValidated},
		{name: "none to invalidated", initial: execution_client.PayloadStatusNone, next: execution_client.PayloadStatusInvalidated, changed: true, effective: execution_client.PayloadStatusInvalidated},
		{name: "optimistic to none", initial: execution_client.PayloadStatusNotValidated, next: execution_client.PayloadStatusNone, available: true, effective: execution_client.PayloadStatusNotValidated},
		{name: "validated to none", initial: execution_client.PayloadStatusValidated, next: execution_client.PayloadStatusNone, available: true, verified: true, effective: execution_client.PayloadStatusValidated},
		{name: "validated to optimistic", initial: execution_client.PayloadStatusValidated, next: execution_client.PayloadStatusNotValidated, available: true, verified: true, effective: execution_client.PayloadStatusValidated},
		{name: "invalidated to none", initial: execution_client.PayloadStatusInvalidated, next: execution_client.PayloadStatusNone, effective: execution_client.PayloadStatusInvalidated},
		{name: "invalidated to optimistic", initial: execution_client.PayloadStatusInvalidated, next: execution_client.PayloadStatusNotValidated, effective: execution_client.PayloadStatusInvalidated},
		{name: "invalidated to validated", initial: execution_client.PayloadStatusInvalidated, next: execution_client.PayloadStatusValidated, effective: execution_client.PayloadStatusInvalidated},
	} {
		t.Run(test.name, func(t *testing.T) {
			unavailableRoot := common.Hash{}
			f := newPayloadVoteTestStore(t, root, true, false)
			f.forkGraph = payloadVoteForkGraph{
				hasEnvelope:        true,
				invalidatedRoots:   map[common.Hash]bool{},
				unavailablePayload: &unavailableRoot,
				acceptedPayloads:   make(map[common.Hash]bool),
			}
			statusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			f.payloadStatusByRoot = statusByRoot

			f.MarkPayloadStatus(root, execHash, test.initial)
			f.payloadStatusByRoot.Add(common.HexToHash("0x9999"), execution_client.PayloadStatusValidated)
			f.headHash = root
			f.headPayloadStatus = cltypes.PayloadStatusFull

			effective := f.MarkPayloadStatus(root, execHash, test.next)
			require.Equal(t, test.effective, effective)
			require.Equal(t, test.available, f.isPayloadAvailable(root))
			require.Equal(t, test.verified, f.IsPayloadVerified(root))
			f.verifiedExecutionPayload.Add(common.HexToHash("0x9999"), struct{}{})
			require.Equal(t, test.verified, f.IsPayloadVerified(root))
			if test.changed {
				require.Equal(t, common.Hash{}, f.headHash)
				require.Equal(t, cltypes.PayloadStatusPending, f.headPayloadStatus)
			} else {
				require.Equal(t, root, f.headHash)
				require.Equal(t, cltypes.PayloadStatusFull, f.headPayloadStatus)
			}
		})
	}
}

func TestPayloadStatusGetterUsesDurableAuthorityAfterEviction(t *testing.T) {
	root := common.HexToHash("0x5678")
	for _, status := range []execution_client.PayloadStatus{
		execution_client.PayloadStatusNone,
		execution_client.PayloadStatusNotValidated,
		execution_client.PayloadStatusValidated,
		execution_client.PayloadStatusInvalidated,
	} {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			unavailableRoot := common.Hash{}
			f := newPayloadVoteTestStore(t, root, true, false)
			f.forkGraph = payloadVoteForkGraph{
				hasEnvelope:        true,
				invalidatedRoots:   map[common.Hash]bool{},
				unavailablePayload: &unavailableRoot,
				acceptedPayloads:   make(map[common.Hash]bool),
			}
			statusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
			require.NoError(t, err)
			f.payloadStatusByRoot = statusByRoot

			f.MarkPayloadStatus(root, common.HexToHash("0xabcd"), status)
			f.payloadStatusByRoot.Add(common.HexToHash("0x9999"), execution_client.PayloadStatusValidated)
			got, found := f.GetRecentExecutionPayloadStatusByRoot(root)
			require.True(t, found)
			require.Equal(t, status, got)
		})
	}
}

func TestRejectedEnvelopePreservesSiblingAndRejectsLateValidation(t *testing.T) {
	root, sibling, executionHash := common.Hash{1}, common.Hash{2}, common.Hash{3}
	for _, status := range []execution_client.PayloadStatus{
		execution_client.PayloadStatusNone, execution_client.PayloadStatusNotValidated,
		execution_client.PayloadStatusValidated, execution_client.PayloadStatusInvalidated,
	} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, true, false)
			unavailableRoot := common.Hash{}
			f.forkGraph = payloadVoteForkGraph{
				hasEnvelope: true, unavailablePayload: &unavailableRoot,
				acceptedPayloads: make(map[common.Hash]bool), rejectedEnvelopes: make(map[common.Hash]bool),
			}
			f.MarkPayloadStatus(root, executionHash, execution_client.PayloadStatusNotValidated)
			f.MarkPayloadVerified(sibling, executionHash)
			var err error
			f.executionPayloadGasLimit, err = lru.New[common.Hash, uint64](2)
			require.NoError(t, err)
			f.selectedHead.Store(&publishedHead{ForkChoiceNode: ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}})
			f.RejectEnvelope(root)
			require.Nil(t, f.selectedHead.Load())
			f.payloadStatusByRoot.Purge()
			envelope := &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: root, Payload: &cltypes.Eth1Block{BlockHash: executionHash}}

			err = f.applyPayloadValidationResultLocked(status, nil, envelope)

			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
			require.False(t, f.isPayloadAvailable(root))
			require.False(t, f.forkGraph.IsBlockInvalid(root))
			require.True(t, f.IsPayloadVerified(sibling))
			require.True(t, f.isPayloadAvailable(sibling))
			got, ok := f.GetRecentExecutionPayloadStatus(executionHash)
			require.True(t, ok)
			require.EqualValues(t, execution_client.PayloadStatusValidated, got)
		})
	}
}

// The anchor's payload counts as NotValidated until the EL answers, with or without an engine.
func TestStoreAnchorEnvelopeMarksPayloadOptimistic(t *testing.T) {
	for _, withEngine := range []bool{false, true} {
		t.Run(fmt.Sprintf("engine=%t", withEngine), func(t *testing.T) {
			root := common.HexToHash("0x5678")
			execHash := common.HexToHash("0xabcd")
			dumpedEnvelope := common.Hash{}

			f := newPayloadVoteTestStore(t, root, true, false)
			f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, dumpedEnvelope: &dumpedEnvelope}
			if withEngine {
				f.engine = execution_client.NewMockExecutionEngine(gomock.NewController(t))
			}
			envelope := &cltypes.SignedExecutionPayloadEnvelope{
				Message: &cltypes.ExecutionPayloadEnvelope{
					BeaconBlockRoot: root,
					Payload:         &cltypes.Eth1Block{BlockHash: execHash},
				},
			}

			require.NoError(t, f.StoreAnchorEnvelope(root, envelope))
			require.False(t, f.IsPayloadVerified(root))
			status, ok := f.GetRecentExecutionPayloadStatus(execHash)
			require.True(t, ok)
			require.Equal(t, execution_client.PayloadStatus(execution_client.PayloadStatusNotValidated), status)
			require.True(t, f.isPayloadAvailable(root))
			require.Equal(t, root, dumpedEnvelope)
		})
	}
}

func TestStoreAnchorEnvelopeDoesNotRestorePrunedPayloadStatus(t *testing.T) {
	root := common.HexToHash("0x5678")
	execHash := common.HexToHash("0xabcd")
	retained := false

	f := newPayloadVoteTestStore(t, root, true, false)
	f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, retained: &retained}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: root,
			Payload:         &cltypes.Eth1Block{BlockHash: execHash},
		},
	}

	err := f.StoreAnchorEnvelope(root, envelope)
	require.ErrorIs(t, err, ErrIgnore)
	_, ok := f.GetRecentExecutionPayloadStatus(execHash)
	require.False(t, ok)
}

func TestStoreAnchorEnvelopeRejectsRootMismatch(t *testing.T) {
	root := common.HexToHash("0x5678")
	otherRoot := common.HexToHash("0x9999")
	execHash := common.HexToHash("0xabcd")

	f := newPayloadVoteTestStore(t, root, true, false)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: otherRoot,
			Payload:         &cltypes.Eth1Block{BlockHash: execHash},
		},
	}

	err := f.StoreAnchorEnvelope(root, envelope)
	require.Error(t, err)
	require.False(t, f.IsPayloadVerified(root))
	_, ok := f.GetRecentExecutionPayloadStatus(execHash)
	require.False(t, ok)
}

func newPtcVoteTestStore(root common.Hash) *ForkChoiceStore {
	cfg := &clparams.MainnetBeaconConfig
	block := &cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{Slot: 0},
	}
	verifiedExecutionPayload, _ := lru.New[common.Hash, struct{}](16)
	verifiedExecutionPayload.Add(root, struct{}{})
	blocks := map[common.Hash]*cltypes.SignedBeaconBlock{root: block}
	envelopes := map[common.Hash]bool{root: true}
	fg := ptcVoteForkGraph{
		envelopes:        envelopes,
		blocks:           blocks,
		acceptedPayloads: map[common.Hash]bool{root: true},
	}
	f := &ForkChoiceStore{
		genesisTime: 0,
		beaconCfg:   cfg,
		forkGraph:   fg,

		verifiedExecutionPayload: verifiedExecutionPayload,
	}
	f.setTimeWithSlotStartsRun(cfg.SecondsPerSlot * 1000)
	return f
}

func newPayloadVoteTestStore(t testing.TB, root common.Hash, hasEnvelope, verified bool) *ForkChoiceStore {
	t.Helper()

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](16)
	require.NoError(t, err)
	if verified {
		verifiedExecutionPayload.Add(root, struct{}{})
	}
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](16)
	require.NoError(t, err)
	eth2Roots, err := lru.New[common.Hash, common.Hash](16)
	require.NoError(t, err)

	acceptedPayloads := map[common.Hash]bool{}
	if verified {
		acceptedPayloads[root] = true
	}
	f := &ForkChoiceStore{
		beaconCfg:                &clparams.MainnetBeaconConfig,
		forkGraph:                payloadVoteForkGraph{hasEnvelope: hasEnvelope, acceptedPayloads: acceptedPayloads},
		eth2Roots:                eth2Roots,
		verifiedExecutionPayload: verifiedExecutionPayload,
		executionPayloadStatus:   executionPayloadStatus,
		payloadStatusByRoot:      payloadStatusByRoot,
		optimisticStore:          optimistic.NewOptimisticStore(),
	}
	f.proposerBoostRoot.Store(common.Hash{})

	majority := int(f.beaconCfg.PtcSize/2) + 1
	f.payloadTimelinessVote.Store(root, ptcVotes(majority, 0))
	f.payloadDataAvailabilityVote.Store(root, ptcVotes(majority, 0))

	return f
}

// The recorded votes count before the payload is applied: the votes alone decide whether the FULL
// variant can still be built on.
func TestPayloadVotesRuleOutFullCountsVotesBeforeThePayloadIsApplied(t *testing.T) {
	root := common.HexToHash("0x1")
	majority := ptcVoteThreshold() + 1
	for _, tc := range []struct {
		name                  string
		timeliness, dataVotes [clparams.PtcSize]int8
		ruledOut              bool
	}{
		{name: "no votes", ruledOut: false},
		{name: "timely and available", timeliness: ptcVotes(majority, 0), dataVotes: ptcVotes(majority, 0), ruledOut: false},
		{name: "not timely", timeliness: ptcVotes(0, majority), dataVotes: ptcVotes(majority, 0), ruledOut: true},
		{name: "data not available", timeliness: ptcVotes(majority, 0), dataVotes: ptcVotes(0, majority), ruledOut: true},
		{name: "not timely without a majority", timeliness: ptcVotes(0, ptcVoteThreshold()), ruledOut: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, false, false)
			f.payloadTimelinessVote.Store(root, tc.timeliness)
			f.payloadDataAvailabilityVote.Store(root, tc.dataVotes)
			require.Equal(t, tc.ruledOut, f.PayloadVotesRuleOutFull(root))
		})
	}
}

func ptcVoteThreshold() int {
	return int(clparams.MainnetBeaconConfig.PtcSize / 2)
}

func ptcVotes(trueVotes, falseVotes int) [clparams.PtcSize]int8 {
	var votes [clparams.PtcSize]int8
	for i := range trueVotes {
		votes[i] = boolToVote(true)
	}
	for i := trueVotes; i < trueVotes+falseVotes; i++ {
		votes[i] = boolToVote(false)
	}
	return votes
}

func hasPayloadStatus(nodes []ForkChoiceNode, status cltypes.PayloadStatus) bool {
	for _, node := range nodes {
		if node.PayloadStatus == status {
			return true
		}
	}
	return false
}

func TestGloasBlockOptimismFollowsExecutionParent(t *testing.T) {
	parentRoot, childRoot := common.Hash{1}, common.Hash{2}
	siblingRoot, otherRoot := common.Hash{3}, common.Hash{4}
	parentHash, childHash := common.Hash{11}, common.Hash{12}
	f := newGloasPayloadTestStore(t)
	f.verifiedExecutionPayloadHashes.Resize(1)
	g := newOptimisticTestGraph(f)
	parent := &cltypes.Eth1Block{BlockHash: parentHash}
	child := &cltypes.Eth1Block{BlockHash: childHash, ParentHash: parentHash}
	other := &cltypes.Eth1Block{BlockHash: common.Hash{14}}
	g.addBlock(parentRoot, parent)
	childBlock := g.addBlock(childRoot, child)
	childBlock.Block.ParentRoot = parentRoot
	g.addBlock(siblingRoot, parent)
	g.addBlock(otherRoot, other)
	parentEnvelope := &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: parentRoot, Payload: parent}
	require.NoError(t, f.applyPayloadValidationResultLocked(execution_client.PayloadStatusNotValidated, nil, parentEnvelope))
	require.False(t, f.IsRootOptimistic(parentRoot))
	require.True(t, f.IsRootOptimistic(childRoot))
	f.RecordGloasPayloadResult(siblingRoot, parent, execution_client.PayloadStatusNotValidated, nil)
	f.RecordGloasPayloadResult(otherRoot, other, execution_client.PayloadStatusValidated, nil)
	require.False(t, f.verifiedExecutionPayloadHashes.Contains(parentRoot))
	require.False(t, f.verifiedExecutionPayloadHashes.Contains(siblingRoot))
	require.True(t, f.IsNodeOptimistic(ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}))
	require.True(t, f.IsNodeOptimistic(ForkChoiceNode{Root: parentRoot, PayloadStatus: cltypes.PayloadStatusFull}))
	childEnvelope := &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: childRoot, Payload: child}
	require.NoError(t, f.applyPayloadValidationResultLocked(execution_client.PayloadStatusValidated, nil, childEnvelope))
	require.False(t, f.IsRootOptimistic(childRoot))
	require.True(t, f.IsPayloadVerified(parentRoot))
	require.True(t, f.IsPayloadVerified(siblingRoot))
}

type optimisticTestGraph struct {
	payloadVoteForkGraph
	cfg    *clparams.BeaconChainConfig
	blocks map[common.Hash]*cltypes.SignedBeaconBlock
}

func newOptimisticTestGraph(f *ForkChoiceStore) *optimisticTestGraph {
	g := &optimisticTestGraph{
		payloadVoteForkGraph: payloadVoteForkGraph{hasEnvelope: true, acceptedPayloads: make(map[common.Hash]bool), rejectedEnvelopes: make(map[common.Hash]bool)},
		cfg:                  f.beaconCfg,
		blocks:               make(map[common.Hash]*cltypes.SignedBeaconBlock),
	}
	f.forkGraph = g
	return g
}

func (g optimisticTestGraph) addBlock(root common.Hash, payload *cltypes.Eth1Block) *cltypes.SignedBeaconBlock {
	block := cltypes.NewSignedBeaconBlock(g.cfg, clparams.GloasVersion)
	block.Block.Slot = payload.SlotNumber
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.BlockHash, bid.ParentBlockHash = payload.BlockHash, payload.ParentHash
	g.blocks[root] = block
	return block
}

func (g optimisticTestGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	b, ok := g.blocks[root]
	return b, ok
}

func (g optimisticTestGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return headerOfBlock(g.blocks, root)
}

func (g optimisticTestGraph) AnchorRoot() common.Hash { return common.Hash{0xaa} }

func (g optimisticTestGraph) IsBlockRetained(root common.Hash) bool {
	return g.blocks[root] != nil
}

func (g optimisticTestGraph) WithRetainedBlock(root common.Hash, visit func(func(common.Hash) bool)) bool {
	if !g.IsBlockRetained(root) {
		return false
	}
	visit(g.IsBlockRetained)
	return true
}

func (g optimisticTestGraph) Prune(slot uint64) error {
	for root, block := range g.blocks {
		if block.Block.Slot < slot {
			delete(g.blocks, root)
		}
	}
	return nil
}

func (g optimisticTestGraph) RangeRetainedBlocks(visit func(common.Hash, *cltypes.BeaconBlock)) {
	for root, block := range g.blocks {
		visit(root, block.Block)
	}
}

func TestInvalidInlinePayloadVerdictSurvivesCacheEviction(t *testing.T) {
	firstRoot, secondRoot := common.Hash{1}, common.Hash{2}
	hash := common.Hash{11}
	for _, tc := range []struct {
		name        string
		verdictRoot common.Hash
	}{
		{"verdict root present in the fork graph", firstRoot},
		{"verdict root absent from the fork graph", common.Hash{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			g := newOptimisticTestGraph(f)
			g.invalidatedRoots = make(map[common.Hash]bool)
			f.verifiedExecutionPayloadHashes.Resize(1)
			f.executionPayloadStatus.Resize(1)
			evictRootAndStatus := func(root common.Hash) {
				t.Helper()
				f.MarkPayloadVerified(common.Hash{3}, common.Hash{12})
				require.False(t, f.verifiedExecutionPayloadHashes.Contains(root))
				require.False(t, f.executionPayloadStatus.Contains(hash))
			}

			for i, root := range []common.Hash{firstRoot, secondRoot} {
				block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
				block.Block.Slot = uint64(i + 1)
				block.Block.Body.ExecutionPayload.BlockHash = hash
				g.blocks[root] = block
			}
			child := &cltypes.Eth1Block{SlotNumber: 3, BlockHash: common.Hash{13}, ParentHash: hash}
			g.addBlock(common.Hash{5}, child).Block.ParentRoot = secondRoot

			f.MarkPayloadInvalid(tc.verdictRoot, hash)
			evictRootAndStatus(tc.verdictRoot)
			link, invalid := f.invalidatedExecutionPayloads.Load(hash)
			require.True(t, invalid)
			require.Nil(t, link, "a hash-only verdict does not establish the execution parent")
			require.True(t, f.IsBlockInvalid(tc.verdictRoot))

			status := f.MarkPayloadStatus(secondRoot, hash, execution_client.PayloadStatusNotValidated)
			require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			require.True(t, f.IsBlockInvalid(secondRoot))

			evictRootAndStatus(secondRoot)
			f.queuePrune(2)
			f.drainQueuedWork()
			require.True(t, f.executionHashMarkedInvalid(hash), "the second block still carries the inline payload")
			f.queuePrune(3)
			f.drainQueuedWork()
			require.False(t, f.executionHashMarkedInvalid(hash), "only the child's parent hash still refers to the payload")
		})
	}
}

func TestInvalidInlinePayloadVerdictReachesRetainedBlocksOutsideCaches(t *testing.T) {
	rootA, rootB, rootC := common.Hash{1}, common.Hash{2}, common.Hash{3}
	hash, otherHash := common.Hash{11}, common.Hash{12}
	for _, tc := range []struct {
		name        string
		priorStatus execution_client.PayloadStatus
	}{
		{"never imported through the engine", execution_client.PayloadStatusNone},
		{"not validated before the verdict", execution_client.PayloadStatusNotValidated},
		{"validated before the verdict", execution_client.PayloadStatusValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			g := newOptimisticTestGraph(f)
			g.invalidatedRoots = make(map[common.Hash]bool)
			f.verifiedExecutionPayloadHashes.Resize(1)
			f.eth2Roots.Resize(1)
			for i, b := range []struct {
				root, hash common.Hash
			}{{rootA, hash}, {rootB, hash}, {rootC, otherHash}} {
				block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
				block.Block.Slot = uint64(i + 1)
				block.Block.Body.ExecutionPayload.BlockHash = b.hash
				g.blocks[b.root] = block
			}
			if tc.priorStatus != execution_client.PayloadStatusNone {
				f.MarkPayloadStatus(rootB, hash, tc.priorStatus)
			}
			f.MarkPayloadStatus(rootC, otherHash, execution_client.PayloadStatusNotValidated)
			require.False(t, f.verifiedExecutionPayloadHashes.Contains(rootB))
			require.False(t, f.eth2Roots.Contains(rootB))

			f.MarkPayloadInvalid(rootA, hash)

			status, _ := f.GetRecentExecutionPayloadStatusByRoot(rootB)
			require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			require.True(t, f.IsBlockInvalid(rootB))
			status, _ = f.GetRecentExecutionPayloadStatusByRoot(rootC)
			require.NotEqualValues(t, execution_client.PayloadStatusInvalidated, status, "retained block with another hash")
			require.False(t, f.IsBlockInvalid(rootC))
			require.True(t, f.IsBlockInvalid(rootA))
		})
	}
}

func TestEnvelopeInvalidVerdictInvalidatesRetainedInlineBlocks(t *testing.T) {
	gloasRoot, fuluRoot := common.Hash{1}, common.Hash{2}
	hash := common.Hash{11}
	for _, tc := range []struct {
		name     string
		inCaches bool
	}{
		{"inline block outside the caches", false},
		{"inline block in the caches", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			g := newOptimisticTestGraph(f)
			g.invalidatedRoots = make(map[common.Hash]bool)
			payload := &cltypes.Eth1Block{BlockHash: hash}
			g.addBlock(gloasRoot, payload)
			fulu := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
			fulu.Block.Body.ExecutionPayload.BlockHash = hash
			g.blocks[fuluRoot] = fulu
			if tc.inCaches {
				f.MarkPayloadStatus(fuluRoot, hash, execution_client.PayloadStatusNotValidated)
			}
			require.Equal(t, tc.inCaches, f.eth2Roots.Contains(fuluRoot))

			f.RecordGloasPayloadResult(gloasRoot, payload, execution_client.PayloadStatusInvalidated, nil)

			require.True(t, f.IsBlockInvalid(fuluRoot))
			require.False(t, f.IsBlockInvalid(gloasRoot))
		})
	}
}

func TestInvalidAncestorInvalidatesInlineBlockWhenTrackedRootIsPruned(t *testing.T) {
	prunedRoot, retainedRoot := common.Hash{1}, common.Hash{2}
	ancestorHash, hash := common.Hash{11}, common.Hash{12}
	f := newGloasPayloadTestStore(t)
	g := newOptimisticTestGraph(f)
	g.invalidatedRoots = make(map[common.Hash]bool)
	block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
	block.Block.Body.ExecutionPayload.BlockHash = hash
	g.blocks[retainedRoot] = block
	f.trackOptimisticPayloadLocked(prunedRoot, &cltypes.Eth1Block{BlockHash: hash, ParentHash: ancestorHash}, payloadInEnvelope)

	f.invalidateOptimisticPayloadsLocked([]common.Hash{ancestorHash})

	require.True(t, f.IsBlockInvalid(retainedRoot))
}

func TestInvalidInlinePayloadVerdictOnRootRemap(t *testing.T) {
	verdictRoot, carrierRoot := common.Hash{1}, common.Hash{2}
	hash, replacementHash := common.Hash{11}, common.Hash{12}
	for _, tc := range []struct {
		name        string
		carriedHash common.Hash
		wantInvalid bool
	}{
		{"retained block carries the hash", hash, true},
		{"retained block carries another hash", common.Hash{13}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			g := newOptimisticTestGraph(f)
			block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
			block.Block.Body.ExecutionPayload.BlockHash = tc.carriedHash
			g.blocks[carrierRoot] = block

			f.MarkPayloadInvalid(verdictRoot, hash)
			f.executionPayloadStatus.Remove(hash)
			f.pruneOptimisticPayloads()
			require.True(t, f.executionHashMarkedInvalid(hash), "the cached root keeps the verdict through pruning")

			f.MarkPayloadStatus(verdictRoot, replacementHash, execution_client.PayloadStatusNotValidated)
			require.Empty(t, f.executionPayloadRoots[hash])
			require.Equal(t, tc.wantInvalid, f.executionHashMarkedInvalid(hash))
		})
	}
}

func TestPruneOptimisticPayloadsKeepsAncestorsOfRetainedEmptyNode(t *testing.T) {
	f := newPayloadVoteTestStore(t, common.Hash{}, true, false)
	g := newOptimisticTestGraph(f)
	parentHash, childHash, orphanHash := common.Hash{11}, common.Hash{12}, common.Hash{13}
	headRoot := common.Hash{4}
	for _, b := range []struct {
		root, hash, parent common.Hash
		slot               uint64
	}{
		{common.Hash{1}, parentHash, common.Hash{}, 1},
		{common.Hash{2}, childHash, parentHash, 2},
		{common.Hash{3}, orphanHash, parentHash, 2},
	} {
		payload := &cltypes.Eth1Block{BlockHash: b.hash, ParentHash: b.parent, SlotNumber: b.slot}
		g.addBlock(b.root, payload)
		f.RecordGloasPayloadResult(b.root, payload, execution_client.PayloadStatusNotValidated, nil)
	}
	g.addBlock(headRoot, &cltypes.Eth1Block{BlockHash: common.Hash{14}, ParentHash: childHash, SlotNumber: 10})
	f.queuePrune(10)
	f.drainQueuedWork()
	require.True(t, f.IsRootOptimistic(headRoot))
	for _, hash := range []common.Hash{parentHash, childHash} {
		_, ok := f.optimisticPayloads.Load(hash)
		require.True(t, ok)
	}
	_, orphan := f.optimisticPayloads.Load(orphanHash)
	require.False(t, orphan)
	f.queuePrune(11)
	f.drainQueuedWork()
	for _, hash := range []common.Hash{parentHash, childHash} {
		_, ok := f.optimisticPayloads.Load(hash)
		require.False(t, ok)
	}
}

func TestGloasInvalidationAfterParentBlockPruned(t *testing.T) {
	for _, tc := range []struct {
		name               string
		evictBeforeVerdict bool
	}{
		{"evict before invalidation", true},
		{"evict after invalidation", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			f.anchorExecutionPayloadBid = nil
			g := newOptimisticTestGraph(f)
			validHash := common.Hash{10}
			parentRoot, childRoot := common.Hash{1}, common.Hash{2}
			parent := &cltypes.Eth1Block{SlotNumber: 1, BlockHash: common.Hash{11}, ParentHash: validHash}
			child := &cltypes.Eth1Block{SlotNumber: 2, BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
			g.addBlock(parentRoot, parent)
			childBlock := g.addBlock(childRoot, child).Block
			childBlock.ParentRoot = parentRoot
			f.RecordGloasPayloadResult(parentRoot, parent, execution_client.PayloadStatusNotValidated, nil)
			f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusNotValidated, nil)
			f.queuePrune(childBlock.Slot)
			f.drainQueuedWork()
			require.False(t, g.IsBlockRetained(parentRoot))
			require.True(t, f.IsRootOptimistic(childRoot))
			if tc.evictBeforeVerdict {
				require.True(t, f.verifiedExecutionPayloadHashes.Remove(parentRoot))
			}

			f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: validHash})
			require.Equal(t, !tc.evictBeforeVerdict, f.verifiedExecutionPayloadHashes.Contains(parentRoot))
			f.verifiedExecutionPayloadHashes.Purge()
			f.eth2Roots.Purge()
			f.executionPayloadStatus.Purge()
			require.ErrorContains(t, f.validateParentPayloadPath(childBlock, false), "parent execution payload is invalid")
			require.True(t, f.cutOffByInvalidation(childRoot))

			f.queuePrune(childBlock.Slot + 1)
			f.drainQueuedWork()
			require.False(t, f.executionHashMarkedInvalid(parent.BlockHash))
		})
	}
}

func TestGloasHeadVerdictValidatesUntrackedHash(t *testing.T) {
	store := newGloasPayloadTestStore(t)
	graph := newOptimisticTestGraph(store)
	root := common.Hash{1}
	payload := &cltypes.Eth1Block{SlotNumber: 10, BlockHash: common.Hash{12}, ParentHash: common.Hash{11}}

	require.False(t, store.ApplyGloasHeadVerdict(payload.BlockHash, true, nil))
	requireCachedValidPayload(t, store, payload.BlockHash)

	graph.addBlock(root, payload)
	status, retained := store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)
	require.True(t, retained)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
}

func TestGloasHeadVerdictSurvivesHashCacheEviction(t *testing.T) {
	store := newGloasPayloadTestStore(t)
	graph := newOptimisticTestGraph(store)
	store.executionPayloadStatus.Resize(1)
	store.payloadStatusByRoot.Resize(1)
	parentRoot, root, otherRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	parent := &cltypes.Eth1Block{SlotNumber: 10, BlockHash: common.Hash{10}, ParentHash: common.Hash{9}}
	payload := &cltypes.Eth1Block{SlotNumber: 11, BlockHash: common.Hash{11}, ParentHash: parent.BlockHash}
	graph.addBlock(parentRoot, parent)
	graph.addBlock(root, payload).Block.ParentRoot = parentRoot
	graph.addBlock(otherRoot, payload).Block.ParentRoot = parentRoot
	store.RecordGloasPayloadResult(parentRoot, parent, execution_client.PayloadStatusNotValidated, nil)
	store.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)

	require.False(t, store.ApplyGloasHeadVerdict(payload.BlockHash, true, nil))
	// A later verdict evicts the head from the one-entry hash cache.
	store.executionPayloadStatus.Add(parent.BlockHash, execution_client.PayloadStatusValidated)
	require.False(t, store.executionPayloadStatus.Contains(payload.BlockHash))
	require.True(t, store.IsPayloadVerified(root))
	head := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusFull}
	require.False(t, store.IsNodeOptimistic(head))

	status, retained := store.RecordGloasPayloadResult(otherRoot, payload, execution_client.PayloadStatusNotValidated, nil)
	require.True(t, retained)
	require.False(t, store.IsNodeOptimistic(head))
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
	require.True(t, store.IsPayloadVerified(otherRoot))
}

func TestGloasHeadRejectionWithoutParentLinkInvalidatesOptimisticChild(t *testing.T) {
	store := newGloasPayloadTestStore(t)
	graph := newOptimisticTestGraph(store)
	root := common.Hash{1}
	child := &cltypes.Eth1Block{SlotNumber: 10, BlockHash: common.Hash{12}, ParentHash: common.Hash{11}}
	graph.addBlock(root, child)
	store.RecordGloasPayloadResult(root, child, execution_client.PayloadStatusNotValidated, nil)

	require.True(t, store.ApplyGloasHeadVerdict(child.ParentHash, false, execution_client.ErrInvalidEnvelope))
	status, known := store.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, known)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	status, known = store.GetRecentExecutionPayloadStatus(child.ParentHash)
	require.True(t, known)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)

	store.executionPayloadStatus.Purge()
	store.queuePrune(child.SlotNumber)
	store.drainQueuedWork()
	require.True(t, store.executionHashMarkedInvalid(child.ParentHash))
	store.queuePrune(child.SlotNumber + 1)
	store.drainQueuedWork()
	require.False(t, store.executionHashMarkedInvalid(child.ParentHash))
}

func TestGloasFullWeightIsExcludedFromAncestors(t *testing.T) {
	root, child := common.Hash{1}, common.Hash{2}
	for _, tc := range []struct {
		name    string
		verdict error
	}{
		{"rejected envelope", execution_client.ErrInvalidEnvelope},
		{"invalidated payload", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPayloadVoteTestStore(t, root, true, false)
			f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, unavailablePayload: new(common.Hash), rejectedEnvelopes: make(map[common.Hash]bool)}
			tree := newGloasWeightTree(f)
			tree.nodes[root] = &gloasWeightNode{directEmpty: 2, directPending: 3, directFull: 5, children: []common.Hash{child}}
			tree.nodes[child] = &gloasWeightNode{parentPayloadStatus: cltypes.PayloadStatusFull, directPending: 10}
			tree.recompute(root)
			require.Equal(t, uint64(15), tree.nodes[root].fullWeight)

			f.RecordGloasPayloadResult(root, &cltypes.Eth1Block{BlockHash: common.Hash{11}}, execution_client.PayloadStatusInvalidated, tc.verdict)
			tree.recompute(root)
			require.Zero(t, tree.nodes[root].fullWeight)
			require.Equal(t, uint64(5), tree.nodes[root].pendingWeight)
		})
	}
}

func TestGloasPayloadOnInvalidatedParentIsInvalidated(t *testing.T) {
	root, childRoot := common.Hash{1}, common.Hash{2}
	f := newPayloadVoteTestStore(t, root, true, false)
	parent := &cltypes.Eth1Block{BlockHash: common.Hash{11}}
	child := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
	f.RecordGloasPayloadResult(root, parent, execution_client.PayloadStatusInvalidated, nil)
	status, retained := f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusNotValidated, nil)
	require.True(t, retained)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

func TestGloasInvalidatedFullStaysExcludedAfterCacheEviction(t *testing.T) {
	for _, firstVerdict := range []bool{true, false} {
		t.Run(fmt.Sprintf("invalid_first_%t", firstVerdict), func(t *testing.T) {
			f := newGloasPayloadTestStore(t)
			g := newOptimisticTestGraph(f)
			g.unavailablePayload = new(common.Hash)
			f.verifiedExecutionPayloadHashes.Resize(1)
			f.eth2Roots.Resize(1)
			f.executionPayloadStatus.Resize(1)
			f.payloadStatusByRoot.Resize(1)
			root, fullChild, emptyChild := common.Hash{1}, common.Hash{2}, common.Hash{3}
			payload := &cltypes.Eth1Block{SlotNumber: 1, BlockHash: common.Hash{11}, ParentHash: common.Hash{10}}
			g.addBlock(root, payload)
			g.addBlock(fullChild, &cltypes.Eth1Block{SlotNumber: 2, BlockHash: common.Hash{12}, ParentHash: payload.BlockHash}).Block.ParentRoot = root
			sibling := &cltypes.Eth1Block{SlotNumber: 2, BlockHash: common.Hash{13}, ParentHash: payload.ParentHash}
			g.addBlock(emptyChild, sibling).Block.ParentRoot = root
			if !firstVerdict {
				f.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusNotValidated, nil)
			}
			f.RecordGloasPayloadResult(root, payload, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: payload.ParentHash})
			tree := newGloasWeightTree(f)
			tree.nodes[root] = &gloasWeightNode{directEmpty: 2, children: []common.Hash{fullChild}}
			tree.nodes[fullChild] = &gloasWeightNode{parentPayloadStatus: cltypes.PayloadStatusFull, directPending: 10}
			tree.recompute(root)
			require.EqualValues(t, 2, tree.nodes[root].pendingWeight)
			f.RecordGloasPayloadResult(emptyChild, sibling, execution_client.PayloadStatusValidated, nil)
			require.True(t, g.IsBlockRetained(root))
			require.False(t, f.verifiedExecutionPayloadHashes.Contains(root))
			require.False(t, f.eth2Roots.Contains(root))
			tree.recompute(root)
			require.EqualValues(t, 2, tree.nodes[root].pendingWeight)

			otherBid := common.Hash{4}
			g.addBlock(otherBid, payload)
			tree.nodes[otherBid] = &gloasWeightNode{directEmpty: 2, directFull: 10}
			tree.recompute(otherBid)
			require.EqualValues(t, 2, tree.nodes[otherBid].pendingWeight)

			f.queuePrune(3)
			f.drainQueuedWork()
			require.False(t, f.executionHashMarkedInvalid(payload.BlockHash))
		})
	}
}

func TestGloasInvalidPayloadInvalidatesTrackedDescendants(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"invalid payload", nil},
		{"null latestValidHash on recheck", execution_client.ErrInvalidEnvelope},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, childRoot, grandchildRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
			f := newPayloadVoteTestStore(t, root, true, false)
			g := newOptimisticTestGraph(f)
			parent := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: common.Hash{10}}
			child := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: parent.BlockHash}
			grandchild := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: child.BlockHash}
			g.addBlock(root, parent)
			g.addBlock(childRoot, child).Block.ParentRoot = root
			g.addBlock(grandchildRoot, grandchild).Block.ParentRoot = childRoot
			f.RecordGloasPayloadResult(root, parent, execution_client.PayloadStatusNotValidated, nil)
			f.RecordGloasPayloadResult(childRoot, child, execution_client.PayloadStatusNotValidated, nil)
			f.RecordGloasPayloadResult(grandchildRoot, grandchild, execution_client.PayloadStatusNotValidated, nil)
			require.True(t, f.IsNodeOptimistic(ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}))

			f.RecordGloasPayloadResult(root, parent, execution_client.PayloadStatusInvalidated, tc.err)

			for _, r := range []common.Hash{root, childRoot, grandchildRoot} {
				status, found := f.GetRecentExecutionPayloadStatusByRoot(r)
				require.True(t, found)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
				require.False(t, f.IsNodeOptimistic(ForkChoiceNode{Root: r, PayloadStatus: cltypes.PayloadStatusFull}))
			}
			require.False(t, f.IsNodeOptimistic(ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}))
			require.True(t, f.cutOffByInvalidation(childRoot))
			emptyChildRoot := common.Hash{4}
			g.addBlock(emptyChildRoot, &cltypes.Eth1Block{ParentHash: parent.ParentHash}).Block.ParentRoot = root
			require.False(t, f.cutOffByInvalidation(emptyChildRoot), "a child can still build on the parent's EMPTY variant")
		})
	}
}

func TestGloasInvalidationFollowsPayloadsAcrossBids(t *testing.T) {
	root, child, sibling := common.Hash{1}, common.Hash{2}, common.Hash{3}
	hash, childHash, validHash := common.Hash{11}, common.Hash{12}, common.Hash{10}
	f := newGloasPayloadTestStore(t)
	f.anchorExecutionPayloadBid = nil
	f.verifiedExecutionPayloadHashes.Resize(1)
	rejected := make(map[common.Hash]bool)
	badRoots := map[common.Hash]bool{}
	f.forkGraph = payloadVoteForkGraph{hasEnvelope: true, rejectedEnvelopes: rejected, invalidatedRoots: badRoots, acceptedPayloads: make(map[common.Hash]bool)}
	parentPayload := &cltypes.Eth1Block{BlockHash: hash, ParentHash: validHash}
	childPayload := &cltypes.Eth1Block{BlockHash: childHash, ParentHash: hash}
	f.RecordGloasPayloadResult(root, parentPayload, execution_client.PayloadStatusNotValidated, nil)
	f.RecordGloasPayloadResult(child, childPayload, execution_client.PayloadStatusNotValidated, nil)
	require.False(t, f.verifiedExecutionPayloadHashes.Contains(root))
	f.RecordGloasPayloadResult(sibling, parentPayload, execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)
	require.True(t, f.IsEnvelopeRejected(sibling))
	require.True(t, f.isPayloadAvailable(root))
	f.RecordGloasPayloadResult(child, childPayload, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: validHash})
	for _, h := range []common.Hash{hash, childHash} {
		require.True(t, f.executionHashMarkedInvalid(h))
	}
	require.False(t, f.isPayloadAvailable(root))
	require.False(t, f.isPayloadAvailable(child))
	require.Empty(t, badRoots)
}

func TestGloasLatestValidHashAcrossInvalidatedPayload(t *testing.T) {
	firstRoot, middleRoot, tipRoot, siblingRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	latestValid := common.Hash{10}
	first := &cltypes.Eth1Block{BlockHash: common.Hash{11}, ParentHash: latestValid}
	middle := &cltypes.Eth1Block{BlockHash: common.Hash{12}, ParentHash: first.BlockHash}
	tip := &cltypes.Eth1Block{BlockHash: common.Hash{13}, ParentHash: middle.BlockHash}
	sibling := &cltypes.Eth1Block{BlockHash: common.Hash{14}, ParentHash: first.BlockHash}
	f := newPayloadVoteTestStore(t, firstRoot, true, false)
	f.RecordGloasPayloadResult(firstRoot, first, execution_client.PayloadStatusNotValidated, nil)
	f.RecordGloasPayloadResult(middleRoot, middle, execution_client.PayloadStatusNotValidated, nil)
	f.RecordGloasPayloadResult(tipRoot, tip, execution_client.PayloadStatusNotValidated, nil)
	f.RecordGloasPayloadResult(siblingRoot, sibling, execution_client.PayloadStatusNotValidated, nil)

	f.RecordGloasPayloadResult(middleRoot, middle, execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)
	require.False(t, f.isPayloadAvailable(tipRoot))

	unknown := &execution_client.InvalidPayloadError{LatestValidHash: common.Hash{99}}
	f.RecordGloasPayloadResult(tipRoot, tip, execution_client.PayloadStatusInvalidated, unknown)
	require.True(t, f.isPayloadAvailable(firstRoot))
	require.True(t, f.isPayloadAvailable(siblingRoot))

	f.RecordGloasPayloadResult(tipRoot, tip, execution_client.PayloadStatusInvalidated, &execution_client.InvalidPayloadError{LatestValidHash: latestValid})
	require.True(t, f.executionHashMarkedInvalid(first.BlockHash))
	require.False(t, f.isPayloadAvailable(siblingRoot))
	require.False(t, f.executionHashMarkedInvalid(latestValid))
}

func TestNotRetainedParentPayloadStatusLookups(t *testing.T) {
	root := common.HexToHash("0x5678")
	execHash := common.HexToHash("0xabcd")
	for name, tc := range map[string]struct {
		status        execution_client.PayloadStatus
		wantByRoot    bool
		wantByRootVal execution_client.PayloadStatus
	}{
		"validated is visible only through the execution hash": {status: execution_client.PayloadStatusValidated},
		"invalidated is also visible by root":                  {status: execution_client.PayloadStatusInvalidated, wantByRoot: true, wantByRootVal: execution_client.PayloadStatusInvalidated},
	} {
		t.Run(name, func(t *testing.T) {
			retained := false
			f := newPayloadVoteTestStore(t, root, false, false)
			f.forkGraph = payloadVoteForkGraph{retained: &retained, acceptedPayloads: map[common.Hash]bool{}}
			f.markPayloadStatusLocked(root, execHash, tc.status)

			status, ok := f.GetRecentExecutionPayloadStatus(f.GetEth1Hash(root))
			require.True(t, ok)
			require.Equal(t, tc.status, status)

			status, ok = f.GetRecentExecutionPayloadStatusByRoot(root)
			require.Equal(t, tc.wantByRoot, ok)
			require.Equal(t, tc.wantByRootVal, status)
		})
	}
}
