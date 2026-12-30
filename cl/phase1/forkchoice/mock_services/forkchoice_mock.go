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

package mock_services

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/das/mock_services"
	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/validator/sync_contribution_pool"
	syncpoolmock "github.com/erigontech/erigon/cl/validator/sync_contribution_pool/mock_services"
	"github.com/erigontech/erigon/common"
)

type ForkChoiceStorageMock struct {
	HeadLate                              bool
	PreparationImports                    forkchoice.PayloadPreparationImports
	ProposerLookaheadVal                  map[common.Hash]solid.Uint64VectorSSZ
	AttestationDataFn                     func(common.Hash, uint64) (solid.AttestationData, bool)
	Ancestors                             map[uint64]forkchoice.ForkChoiceNode
	AncestorFn                            func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode
	AncestorCalls                         atomic.Int64
	AnchorSlotVal                         uint64
	AnchorRootVal                         common.Hash
	AnchorExecutionPayloadBuilderIndexVal uint64
	AnchorExecutionPayloadBuilderIndexOK  bool
	FinalizedCheckpointVal                solid.Checkpoint
	FinalizedSlotVal                      uint64
	LowestAvailableSlotVal                *uint64
	RandaoMixVal                          map[common.Hash]map[uint64]common.Hash
	HeadVal                               common.Hash
	HeadSlotVal                           uint64
	IsHeadOptimisticVal                   bool
	HeadPayloadStatusVal                  cltypes.PayloadStatus
	lastExecutionHead                     atomic.Value
	BlockProcessingVal                    bool
	GetHeadNodeFn                         func() (forkchoice.ForkChoiceNode, uint64, error)
	TryGetHeadNodeFn                      func() (forkchoice.ForkChoiceNode, bool)
	IsBlobDataAvailableFn                 func(common.Hash) bool
	IsNodeOptimisticFn                    func(forkchoice.ForkChoiceNode) bool
	GetStateAtBlockRootFn                 func(common.Hash) (*state.CachingBeaconState, error)
	ViewStateAtBlockRootFn                func(common.Hash, func(*state.CachingBeaconState) error) error
	ViewNextEpochStateFn                  func(common.Hash, uint64, func(*state.CachingBeaconState) error) (bool, error)
	NextEpochStateParentRoot              common.Hash
	NextEpochState                        *state.CachingBeaconState
	ViewCurrentStateAtBlockRootFn         func(common.Hash, func(*state.CachingBeaconState) error) error
	HighestSeenVal                        uint64
	StallObservedVal                      bool
	// HighestImportedDescendantVal is the slot of the highest imported descendant of any root,
	// unless HasImportedDescendantAfterFn is set.
	HighestImportedDescendantVal uint64
	HasImportedDescendantAfterFn func(root common.Hash, slot uint64) bool
	JustifiedCheckpointVal       solid.Checkpoint
	JustifiedSlotVal             uint64
	ProposerBoostRootVal         common.Hash
	SlotVal                      uint64
	RejectsAttesterSlashingsFn   func(slot uint64) bool
	RejectsStandaloneFn          func() bool
	TimeVal                      uint64

	ParticipationVal map[uint64]*solid.ParticipationBitList

	IsRootOptimisticVal bool
	IsRootOptimisticFn  func(common.Hash) bool

	StateAtBlockRootVal                                map[common.Hash]*state.CachingBeaconState
	BlockRewardsVal                                    map[common.Hash]*eth2.BlockRewardsCollector
	StateAtSlotVal                                     map[uint64]*state.CachingBeaconState
	GetSyncCommitteesVal                               map[uint64][2]*solid.SyncCommittee
	GetFinalityCheckpointsVal                          map[common.Hash][3]solid.Checkpoint
	PendingConsolidationsVal                           map[common.Hash]*solid.ListSSZ[*solid.PendingConsolidation]
	PendingDepositsVal                                 map[common.Hash]*solid.ListSSZ[*solid.PendingDeposit]
	PendingPartialWithdrawalsVal                       map[common.Hash]*solid.ListSSZ[*solid.PendingPartialWithdrawal]
	WeightsMock                                        []forkchoice.ForkNode
	LightClientBootstraps                              map[common.Hash]*cltypes.LightClientBootstrap
	NewestLCUpdate                                     *cltypes.LightClientUpdate
	NewestLCFinalityUpdate                             *cltypes.LightClientUpdate
	LCUpdates                                          map[uint64]*cltypes.LightClientUpdate
	SyncContributionPool                               sync_contribution_pool.SyncContributionPool
	Headers                                            map[common.Hash]*cltypes.BeaconBlockHeader
	Blocks                                             map[common.Hash]*cltypes.SignedBeaconBlock
	Envelopes                                          map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	envelopesMu                                        sync.RWMutex
	executionPayloadMu                                 sync.RWMutex
	HasEnvelopeFunc                                    func(common.Hash) bool
	IsEnvelopeRejectedFunc                             func(common.Hash) bool
	ExecutionPayloadInvalidatedFunc                    func(common.Hash, common.Hash) bool
	ProcessedPayloads                                  map[common.Hash]struct{}
	InvalidBlocks                                      map[common.Hash]struct{}
	ExecutionPayloadReceivedAt                         map[common.Hash]time.Time
	RememberEnvelopeArrivalFunc                        func(*cltypes.SignedExecutionPayloadEnvelope, time.Time)
	VerifiedPayloads                                   map[common.Hash]bool
	OnBlockErr                                         error
	OnExecutionPayloadErr                              error
	OnExecutionPayloadCheckBlobData                    bool
	OnExecutionPayloadCalled                           bool
	ApplyLocalSelfBuildEnvelopeErr                     error
	OnExecutionPayloadFn                               func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error
	OnExecutionPayloadAtFn                             func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error
	ValidateBlockForPublishingFn                       func(*cltypes.SignedBeaconBlock, bool) error
	OnTickFn                                           func(uint64)
	ValidateExecutionPayloadEnvelopeErr                error
	ValidateExecutionPayloadEnvelopeFunc               func(context.Context, *cltypes.SignedExecutionPayloadEnvelope) error
	ValidateExecutionPayloadEnvelopeForGossipErr       error
	ValidateExecutionPayloadEnvelopeForGossipCalled    bool
	ValidateExecutionPayloadEnvelopeForGossipFunc      func(*cltypes.SignedExecutionPayloadEnvelope) error
	ClaimExecutionPayloadEnvelopeForGossipFunc         func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error)
	TryClaimExecutionPayloadEnvelopeForGossipFunc      func(common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error)
	ValidateExecutionPayloadEnvelopeForConsensusErr    error
	ValidateExecutionPayloadEnvelopeForConsensusCalled bool
	EnvelopeGossipAdmissions                           forkchoice.ExecutionPayloadEnvelopeAdmissions
	ReadEnvelopeFromDiskFunc                           func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error)
	GetBeaconCommitteeMock                             func(slot, committeeIndex uint64) ([]uint64, error)
	HeadLacksTargetShuffling                           bool
	TargetBeaconCommitteeFn                            func(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error)
	ResolveTargetCommitteesFn                          func(target solid.Checkpoint, claimBuild func() bool) (forkchoice.TargetCommitteeView, error)

	Pool pool.OperationsPool

	Eth1Hashes map[common.Hash]common.Hash

	// Mock for PeerDas
	MockPeerDas *mock_services.MockPeerDas

	ShouldExtendPayloadVal bool
	ShouldBuildOnFullVal   *bool

	RetryPendingEnvelopeFunc func(ctx context.Context, blockRoot common.Hash) time.Time
	PendingEnvelopeRoots     map[common.Hash]struct{}
	ApplyInFlightRoots       map[common.Hash]struct{}
	VotesRuleOutFullRoots    map[common.Hash]struct{}

	// [New in Gloas:EIP7732] Execution payload status by execution block hash
	ExecutionPayloadStatusMap map[common.Hash]execution_client.PayloadStatus
	PayloadStatusByRootMap    map[common.Hash]execution_client.PayloadStatus
	// [New in Gloas:EIP7732] Execution payload gas limit by execution block hash
	ExecutionPayloadGasLimitMap map[common.Hash]uint64
	// GossipExecutionPayloadGasLimitMap holds payloads whose envelope passed gossip validation.
	GossipExecutionPayloadGasLimitMap map[common.Hash]uint64
	GossipEnvelopes                   map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
}

func (f *ForkChoiceStorageMock) BeginPayloadImport(slot uint64) func() {
	return f.PreparationImports.BeginImport(slot)
}

func (f *ForkChoiceStorageMock) PayloadImportInProgress(slot uint64) bool {
	return f.PreparationImports.ImportInProgress(slot)
}

func (f *ForkChoiceStorageMock) BeginPendingPayloadEnvelope(blockRoot common.Hash) func() {
	return f.PreparationImports.BeginPendingEnvelope(blockRoot)
}

func (f *ForkChoiceStorageMock) TryBeginPayloadPreparation(ctx context.Context, firstSlot, lastSlot uint64) (context.Context, func() bool, bool) {
	return f.PreparationImports.TryBegin(ctx, firstSlot, lastSlot, nil, f.pendingEnvelopeSlot)
}

func (f *ForkChoiceStorageMock) pendingEnvelopeSlot(root common.Hash) (uint64, bool) {
	if f.HasEnvelope(root) {
		return 0, false
	}
	if block := f.Blocks[root]; block != nil && block.Block != nil {
		return block.Block.Slot, true
	}
	return 0, false
}

func makeSyncContributionPoolMock(t *testing.T) sync_contribution_pool.SyncContributionPool {
	ctrl := gomock.NewController(t)
	type syncContributionKey struct {
		slot              uint64
		subcommitteeIndex uint64
		beaconBlockRoot   common.Hash
	}
	u := map[syncContributionKey]*cltypes.Contribution{}
	pool := syncpoolmock.NewMockSyncContributionPool(ctrl)
	pool.EXPECT().
		AddSyncContribution(gomock.Any()).
		DoAndReturn(func(contribution *cltypes.Contribution) error {
			key := syncContributionKey{
				slot:              contribution.Slot,
				subcommitteeIndex: contribution.SubcommitteeIndex,
				beaconBlockRoot:   contribution.BeaconBlockRoot,
			}
			u[key] = contribution
			return nil
		}).
		AnyTimes()
	pool.EXPECT().
		GetSyncContribution(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(slot uint64, subcommitteeIndex uint64, beaconBlockRoot common.Hash) (*cltypes.Contribution, error) {
			key := syncContributionKey{
				slot:              slot,
				subcommitteeIndex: subcommitteeIndex,
				beaconBlockRoot:   beaconBlockRoot,
			}
			return u[key], nil
		}).
		AnyTimes()
	pool.EXPECT().
		AddSyncCommitteeMessage(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(headState *state.CachingBeaconState, subCommitee uint64, message *cltypes.SyncCommitteeMessage) error {
			key := syncContributionKey{
				slot:              message.Slot,
				subcommitteeIndex: subCommitee,
				beaconBlockRoot:   message.BeaconBlockRoot,
			}
			u[key] = &cltypes.Contribution{
				Slot:              message.Slot,
				SubcommitteeIndex: subCommitee,
				BeaconBlockRoot:   message.BeaconBlockRoot,
				AggregationBits:   make([]byte, cltypes.DefaultSyncCommitteeAggregationBitsSize),
			}
			return nil
		}).AnyTimes()
	pool.EXPECT().
		GetSyncAggregate(gomock.Any(), gomock.Any()).
		Return(cltypes.NewSyncAggregate(), nil).
		AnyTimes()
	return pool
}

func NewForkChoiceStorageMock(t *testing.T) *ForkChoiceStorageMock {
	ctrl := gomock.NewController(t)
	mockPeerDas := mock_services.NewMockPeerDas(ctrl)
	mockPeerDasStateReader := peerdasstatemock.NewMockPeerDasStateReader(ctrl)

	// Set up default expectations for the mock
	mockPeerDas.EXPECT().
		DownloadColumnsAndRecoverBlobs(gomock.Any(), gomock.Any()).
		Return(nil).
		AnyTimes()
	mockPeerDas.EXPECT().
		IsDataAvailable(gomock.Any(), gomock.Any()).
		Return(true, nil).
		AnyTimes()
	mockPeerDas.EXPECT().
		PruneBelow(gomock.Any(), gomock.Any()).
		Return(nil).
		AnyTimes()
	mockPeerDas.EXPECT().
		UpdateValidatorsCustody(gomock.Any()).
		AnyTimes()
	mockPeerDas.EXPECT().
		TryScheduleRecover(gomock.Any(), gomock.Any()).
		Return(nil).
		AnyTimes()
	mockPeerDas.EXPECT().
		StateReader().
		Return(mockPeerDasStateReader).
		AnyTimes()

	// Set up default expectations for the PeerDasStateReader mock
	mockPeerDasStateReader.EXPECT().
		GetEarliestAvailableSlot().
		Return(uint64(0)).
		AnyTimes()
	mockPeerDasStateReader.EXPECT().
		GetRealCgc().
		Return(uint64(0)).
		AnyTimes()
	mockPeerDasStateReader.EXPECT().
		GetAdvertisedCgc().
		Return(uint64(0)).
		AnyTimes()

	return &ForkChoiceStorageMock{
		Ancestors:                         make(map[uint64]forkchoice.ForkChoiceNode),
		AnchorSlotVal:                     0,
		FinalizedCheckpointVal:            solid.Checkpoint{},
		FinalizedSlotVal:                  0,
		HeadVal:                           common.Hash{},
		HeadPayloadStatusVal:              cltypes.PayloadStatusFull,
		HighestSeenVal:                    0,
		JustifiedCheckpointVal:            solid.Checkpoint{},
		JustifiedSlotVal:                  0,
		ProposerBoostRootVal:              common.Hash{},
		SlotVal:                           0,
		TimeVal:                           0,
		StateAtBlockRootVal:               make(map[common.Hash]*state.CachingBeaconState),
		StateAtSlotVal:                    make(map[uint64]*state.CachingBeaconState),
		GetSyncCommitteesVal:              make(map[uint64][2]*solid.SyncCommittee),
		GetFinalityCheckpointsVal:         make(map[common.Hash][3]solid.Checkpoint),
		LightClientBootstraps:             make(map[common.Hash]*cltypes.LightClientBootstrap),
		LCUpdates:                         make(map[uint64]*cltypes.LightClientUpdate),
		Headers:                           make(map[common.Hash]*cltypes.BeaconBlockHeader),
		Blocks:                            make(map[common.Hash]*cltypes.SignedBeaconBlock),
		Envelopes:                         make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
		ExecutionPayloadReceivedAt:        make(map[common.Hash]time.Time),
		PendingEnvelopeRoots:              make(map[common.Hash]struct{}),
		GetBeaconCommitteeMock:            nil,
		Eth1Hashes:                        make(map[common.Hash]common.Hash),
		ShouldExtendPayloadVal:            true,
		SyncContributionPool:              makeSyncContributionPoolMock(t),
		MockPeerDas:                       mockPeerDas,
		ExecutionPayloadStatusMap:         make(map[common.Hash]execution_client.PayloadStatus),
		PayloadStatusByRootMap:            make(map[common.Hash]execution_client.PayloadStatus),
		ExecutionPayloadGasLimitMap:       make(map[common.Hash]uint64),
		GossipExecutionPayloadGasLimitMap: make(map[common.Hash]uint64),
	}
}

func (f *ForkChoiceStorageMock) GetPeerDas() das.PeerDas {
	return f.MockPeerDas
}

func (f *ForkChoiceStorageMock) Ancestor(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
	f.AncestorCalls.Add(1)
	if f.AncestorFn != nil {
		return f.AncestorFn(root, slot)
	}
	return f.Ancestors[slot]
}

func (f *ForkChoiceStorageMock) AttestationData(headRoot common.Hash, slot uint64) (solid.AttestationData, bool) {
	if f.AttestationDataFn == nil {
		return solid.AttestationData{}, false
	}
	return f.AttestationDataFn(headRoot, slot)
}

func (f *ForkChoiceStorageMock) AnchorSlot() uint64 {
	return f.AnchorSlotVal
}

func (f *ForkChoiceStorageMock) AnchorRoot() common.Hash {
	return f.AnchorRootVal
}

func (f *ForkChoiceStorageMock) AnchorExecutionPayloadBuilderIndex() (uint64, bool) {
	return f.AnchorExecutionPayloadBuilderIndexVal, f.AnchorExecutionPayloadBuilderIndexOK
}

func (f *ForkChoiceStorageMock) Engine() execution_client.ExecutionEngine {
	panic("implement me")
}

func (f *ForkChoiceStorageMock) FinalizedCheckpoint() solid.Checkpoint {
	return f.FinalizedCheckpointVal
}

func (f *ForkChoiceStorageMock) FinalizedSlot() uint64 {
	return f.FinalizedSlotVal
}

func (f *ForkChoiceStorageMock) GetEth1Hash(eth2Root common.Hash) common.Hash {
	if f.Eth1Hashes != nil {
		return f.Eth1Hashes[eth2Root]
	}
	return common.Hash{}
}

func (f *ForkChoiceStorageMock) GetExecutionFinalityHashes(head, finalizedFallback, safeFallback common.Hash) (common.Hash, common.Hash) {
	return finalizedFallback, safeFallback
}

func (f *ForkChoiceStorageMock) GetFinalizedExecutionHash(eth2Root common.Hash) common.Hash {
	return f.GetEth1Hash(eth2Root)
}

func (f *ForkChoiceStorageMock) GetHead(_ *state.CachingBeaconState) (common.Hash, uint64, error) {
	return f.HeadVal, f.HeadSlotVal, nil
}

func (f *ForkChoiceStorageMock) HeadStateHasTargetShuffling(*state.CachingBeaconState, common.Hash, solid.Checkpoint) bool {
	return !f.HeadLacksTargetShuffling
}

func (f *ForkChoiceStorageMock) TargetBeaconCommittee(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error) {
	if f.TargetBeaconCommitteeFn == nil {
		return nil, 0, errors.New("target beacon committee not implemented")
	}
	return f.TargetBeaconCommitteeFn(target, slot, committeeIndex, claimBuild)
}

func (f *ForkChoiceStorageMock) ResolveTargetCommittees(target solid.Checkpoint, claimBuild func() bool) (forkchoice.TargetCommitteeView, error) {
	if f.ResolveTargetCommitteesFn == nil {
		return nil, errors.New("target committee view not implemented")
	}
	return f.ResolveTargetCommitteesFn(target, claimBuild)
}

func (f *ForkChoiceStorageMock) HighestSeen() uint64 {
	return f.HighestSeenVal
}

func (f *ForkChoiceStorageMock) StallObserved(uint64) bool {
	return f.StallObservedVal
}

func (f *ForkChoiceStorageMock) HasImportedDescendantAfter(root common.Hash, slot uint64) bool {
	if f.HasImportedDescendantAfterFn != nil {
		return f.HasImportedDescendantAfterFn(root, slot)
	}
	return f.HighestImportedDescendantVal > slot
}

func (f *ForkChoiceStorageMock) BlockProcessing() bool {
	return f.BlockProcessingVal
}

func (f *ForkChoiceStorageMock) JustifiedCheckpoint() solid.Checkpoint {
	return f.JustifiedCheckpointVal
}

func (f *ForkChoiceStorageMock) JustifiedSlot() uint64 {
	return f.JustifiedSlotVal
}

func (f *ForkChoiceStorageMock) ProposerBoostRoot() common.Hash {
	return f.ProposerBoostRootVal
}

func (f *ForkChoiceStorageMock) GetStateAtBlockRoot(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	if f.GetStateAtBlockRootFn != nil {
		return f.GetStateAtBlockRootFn(blockRoot)
	}
	st := f.StateAtBlockRootVal[blockRoot]
	if st == nil {
		return nil, nil
	}
	return st.Copy()
}

func (f *ForkChoiceStorageMock) GetOwnedStateAtBlockRoot(blockRoot common.Hash, _ *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	return f.GetStateAtBlockRoot(blockRoot)
}

func (f *ForkChoiceStorageMock) GetPooledStateAtBlockRoot(blockRoot common.Hash) (*state.CachingBeaconState, func(), error) {
	st, err := f.GetStateAtBlockRoot(blockRoot)
	return st, func() {}, err
}

func (f *ForkChoiceStorageMock) ViewNextEpochState(parentRoot common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error) {
	if f.ViewNextEpochStateFn != nil {
		return f.ViewNextEpochStateFn(parentRoot, slot, fn)
	}
	if f.NextEpochState == nil || f.NextEpochStateParentRoot != parentRoot || f.NextEpochState.Slot() != slot {
		return false, nil
	}
	return true, fn(f.NextEpochState)
}

func (f *ForkChoiceStorageMock) ViewStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error {
	if f.ViewStateAtBlockRootFn != nil {
		return f.ViewStateAtBlockRootFn(blockRoot, fn)
	}
	blockState, err := f.GetStateAtBlockRoot(blockRoot)
	if err != nil {
		return err
	}
	if blockState == nil {
		return errors.New("block state not found")
	}
	return fn(blockState)
}

func (f *ForkChoiceStorageMock) ViewCurrentStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error {
	if f.ViewCurrentStateAtBlockRootFn != nil {
		return f.ViewCurrentStateAtBlockRootFn(blockRoot, fn)
	}
	blockState := f.StateAtBlockRootVal[blockRoot]
	if blockState == nil {
		return nil
	}
	return fn(blockState)
}

func (f *ForkChoiceStorageMock) GetFinalityCheckpoints(
	blockRoot common.Hash,
) (solid.Checkpoint, solid.Checkpoint, solid.Checkpoint, bool) {
	oneNil := f.GetFinalityCheckpointsVal[blockRoot][0] != solid.Checkpoint{} &&
		f.GetFinalityCheckpointsVal[blockRoot][1] != solid.Checkpoint{} &&
		f.GetFinalityCheckpointsVal[blockRoot][2] != solid.Checkpoint{}

	return f.GetFinalityCheckpointsVal[blockRoot][0], f.GetFinalityCheckpointsVal[blockRoot][1], f.GetFinalityCheckpointsVal[blockRoot][2], oneNil
}

func (f *ForkChoiceStorageMock) GetSyncCommittees(
	period uint64,
) (*solid.SyncCommittee, *solid.SyncCommittee, bool) {
	return f.GetSyncCommitteesVal[period][0], f.GetSyncCommitteesVal[period][1], f.GetSyncCommitteesVal[period][0] != nil &&
		f.GetSyncCommitteesVal[period][1] != nil
}

func (f *ForkChoiceStorageMock) Slot() uint64 {
	return f.SlotVal
}

func (f *ForkChoiceStorageMock) Time() uint64 {
	return f.TimeVal
}

func (f *ForkChoiceStorageMock) OnAttestation(
	attestation *solid.Attestation,
	fromBlock, insert bool,
) error {
	f.Pool.AttestationsPool.Insert(attestation.Signature, attestation)
	return nil
}

func (f *ForkChoiceStorageMock) RejectsAttesterSlashings(slot uint64) bool {
	return f.RejectsAttesterSlashingsFn != nil && f.RejectsAttesterSlashingsFn(slot)
}

func (f *ForkChoiceStorageMock) RejectsStandaloneAttesterSlashings() bool {
	return f.RejectsStandaloneFn != nil && f.RejectsStandaloneFn()
}

func (f *ForkChoiceStorageMock) OnAttesterSlashing(
	attesterSlashing *cltypes.AttesterSlashing,
	test, validateKnown bool,
) error {
	f.Pool.AttesterSlashingsPool.Insert(
		pool.ComputeKeyForAttesterSlashing(attesterSlashing),
		attesterSlashing,
	)
	return nil
}

func (f *ForkChoiceStorageMock) OnBlock(
	ctx context.Context,
	block *cltypes.SignedBeaconBlock,
	newPayload bool,
	fullValidation bool,
	checkDataAvaiability bool,
) error {
	return f.OnBlockErr
}

func (f *ForkChoiceStorageMock) OnBlockWithEquivocationCheck(
	ctx context.Context,
	block *cltypes.SignedBeaconBlock,
	newPayload bool,
	fullValidation bool,
	checkDataAvaiability bool,
) error {
	if block != nil && block.Block != nil {
		root, err := block.Block.HashSSZ()
		if err != nil {
			return err
		}
		if f.HasBlockEquivocation(block.Block.Slot, block.Block.ProposerIndex, root) {
			return errors.New("block conflicts with a previously validated proposal")
		}
	}
	return f.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
}

func (f *ForkChoiceStorageMock) ValidateBlockForPublishing(block *cltypes.SignedBeaconBlock, rejectEquivocation bool) error {
	if f.ValidateBlockForPublishingFn != nil {
		return f.ValidateBlockForPublishingFn(block, rejectEquivocation)
	}
	if block == nil || block.Block == nil {
		return fmt.Errorf("%w: missing beacon block", forkchoice.ErrBlockInvalid)
	}
	root, err := block.Block.HashSSZ()
	if err != nil {
		return fmt.Errorf("%w: %w", forkchoice.ErrBlockInvalid, err)
	}
	if _, known := f.Headers[root]; known {
		stored, ok := f.Blocks[root]
		if !ok || stored == nil || stored.Block == nil || stored.Version() != block.Version() || stored.Signature != block.Signature {
			return fmt.Errorf("%w: published block does not match the validated block for its root", forkchoice.ErrBlockInvalid)
		}
	} else if block.Block.Slot <= f.FinalizedSlotVal {
		return fmt.Errorf("%w: block is at or below the finalized validation horizon", forkchoice.ErrBlockInvalid)
	}
	return nil
}

func (f *ForkChoiceStorageMock) OnExecutionPayload(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool) error {
	f.envelopesMu.Lock()
	f.OnExecutionPayloadCalled = true
	f.OnExecutionPayloadCheckBlobData = checkBlobData
	f.envelopesMu.Unlock()
	if f.OnExecutionPayloadFn != nil {
		return f.OnExecutionPayloadFn(ctx, signedEnvelope, checkBlobData, validatePayload)
	}
	f.envelopesMu.Lock()
	defer f.envelopesMu.Unlock()
	if f.OnExecutionPayloadErr == nil && signedEnvelope != nil && signedEnvelope.Message != nil {
		if f.Envelopes == nil {
			f.Envelopes = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
		}
		f.Envelopes[signedEnvelope.Message.BeaconBlockRoot] = signedEnvelope
	}
	return f.OnExecutionPayloadErr
}

func (f *ForkChoiceStorageMock) OnExecutionPayloadAt(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool, receivedAt time.Time) error {
	if f.OnExecutionPayloadAtFn != nil {
		return f.OnExecutionPayloadAtFn(ctx, signedEnvelope, checkBlobData, validatePayload, receivedAt)
	}
	return f.OnExecutionPayload(ctx, signedEnvelope, checkBlobData, validatePayload)
}

func (f *ForkChoiceStorageMock) ValidateExecutionPayloadEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if f.ValidateExecutionPayloadEnvelopeFunc != nil {
		return f.ValidateExecutionPayloadEnvelopeFunc(ctx, signedEnvelope)
	}
	return f.ValidateExecutionPayloadEnvelopeErr
}

func (f *ForkChoiceStorageMock) ValidateExecutionPayloadEnvelopeForGossip(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if f.ValidateExecutionPayloadEnvelopeForGossipFunc != nil {
		return f.ValidateExecutionPayloadEnvelopeForGossipFunc(envelope)
	}
	f.ValidateExecutionPayloadEnvelopeForGossipCalled = true
	return f.ValidateExecutionPayloadEnvelopeForGossipErr
}

func (f *ForkChoiceStorageMock) QueuePendingExecutionPayloadEnvelope(envelope *cltypes.SignedExecutionPayloadEnvelope, _ time.Time) {
	f.executionPayloadMu.Lock()
	defer f.executionPayloadMu.Unlock()
	if f.PendingEnvelopeRoots == nil {
		f.PendingEnvelopeRoots = make(map[common.Hash]struct{})
	}
	f.PendingEnvelopeRoots[envelope.Message.BeaconBlockRoot] = struct{}{}
}

func (f *ForkChoiceStorageMock) RecordValidatedEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	f.RecordExecutionPayloadArrival(signed.Message.BeaconBlockRoot, signed.Message.Payload.SlotNumber, receivedAt)
}

func (f *ForkChoiceStorageMock) RecordKnownEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	root := signed.Message.BeaconBlockRoot
	if !f.IsEnvelopeRejected(root) && !f.ExecutionPayloadInvalidated(root, signed.Message.Payload.BlockHash) {
		f.RecordExecutionPayloadArrival(root, signed.Message.Payload.SlotNumber, receivedAt)
	}
}

func (f *ForkChoiceStorageMock) RememberEnvelopeArrival(signed *cltypes.SignedExecutionPayloadEnvelope, receivedAt time.Time) {
	if f.RememberEnvelopeArrivalFunc != nil {
		f.RememberEnvelopeArrivalFunc(signed, receivedAt)
	}
}

func (f *ForkChoiceStorageMock) RecordExecutionPayloadArrival(blockRoot common.Hash, _ uint64, receivedAt time.Time) {
	f.executionPayloadMu.Lock()
	defer f.executionPayloadMu.Unlock()
	if f.ExecutionPayloadReceivedAt == nil {
		f.ExecutionPayloadReceivedAt = make(map[common.Hash]time.Time)
	}
	if first, ok := f.ExecutionPayloadReceivedAt[blockRoot]; !ok || receivedAt.Before(first) {
		f.ExecutionPayloadReceivedAt[blockRoot] = receivedAt
	}
}

func (f *ForkChoiceStorageMock) ClaimExecutionPayloadEnvelopeForGossip(
	ctx context.Context,
	beaconBlockRoot common.Hash,
	builderIndex uint64,
) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
	if f.ClaimExecutionPayloadEnvelopeForGossipFunc != nil {
		return f.ClaimExecutionPayloadEnvelopeForGossipFunc(ctx, beaconBlockRoot, builderIndex)
	}
	if err := ctx.Err(); err != nil {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	token, err := f.EnvelopeGossipAdmissions.Claim(ctx, beaconBlockRoot, builderIndex)
	if err != nil {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	if f.HasEnvelope(beaconBlockRoot) {
		f.EnvelopeGossipAdmissions.Finish(token, true)
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired
	}
	if err := ctx.Err(); err != nil {
		f.EnvelopeGossipAdmissions.Finish(token, false)
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	return token, nil
}

func (f *ForkChoiceStorageMock) TryClaimExecutionPayloadEnvelopeForGossip(
	beaconBlockRoot common.Hash,
	builderIndex uint64,
) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
	if f.TryClaimExecutionPayloadEnvelopeForGossipFunc != nil {
		return f.TryClaimExecutionPayloadEnvelopeForGossipFunc(beaconBlockRoot, builderIndex)
	}
	if f.HasEnvelope(beaconBlockRoot) {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired
	}
	token, err := f.EnvelopeGossipAdmissions.TryClaim(beaconBlockRoot, builderIndex)
	if err != nil {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, err
	}
	if f.HasEnvelope(beaconBlockRoot) {
		f.EnvelopeGossipAdmissions.Finish(token, true)
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeLookupRequired
	}
	return token, nil
}

func (f *ForkChoiceStorageMock) FinishExecutionPayloadEnvelopeForGossip(
	token forkchoice.ExecutionPayloadEnvelopeAdmissionToken,
	seen bool,
) {
	f.EnvelopeGossipAdmissions.Finish(token, seen)
}

func (f *ForkChoiceStorageMock) ForgetExecutionPayloadEnvelopeForGossip(beaconBlockRoot common.Hash, builderIndex uint64) {
	f.EnvelopeGossipAdmissions.ForgetSeen(beaconBlockRoot, builderIndex)
}

func (f *ForkChoiceStorageMock) ValidateExecutionPayloadEnvelopeForConsensus(_ context.Context, _ *cltypes.SignedExecutionPayloadEnvelope, _ bool) error {
	f.ValidateExecutionPayloadEnvelopeForConsensusCalled = true
	return f.ValidateExecutionPayloadEnvelopeForConsensusErr
}

func (f *ForkChoiceStorageMock) ExecutionPayloadInvalidated(blockRoot, executionBlockHash common.Hash) bool {
	return f.ExecutionPayloadInvalidatedFunc != nil && f.ExecutionPayloadInvalidatedFunc(blockRoot, executionBlockHash)
}

func (f *ForkChoiceStorageMock) ApplyLocalSelfBuildEnvelope(ctx context.Context, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	return f.ApplyLocalSelfBuildEnvelopeErr
}

func (f *ForkChoiceStorageMock) StoreAnchorEnvelope(blockRoot common.Hash, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	return nil
}

func (f *ForkChoiceStorageMock) OnGossipPayloadAttestationMessage(ctx context.Context, msg *cltypes.PayloadAttestationMessage, verifySignature forkchoice.PayloadAttestationSignatureVerifier) error {
	return nil
}

func (f *ForkChoiceStorageMock) OnTick(timeMs uint64) {
	if f.OnTickFn != nil {
		f.OnTickFn(timeMs)
		return
	}
	panic("implement me")
}

func (f *ForkChoiceStorageMock) BlockRewards(root common.Hash) (*eth2.BlockRewardsCollector, bool) {
	rewards, ok := f.BlockRewardsVal[root]
	return rewards, ok
}

func (f *ForkChoiceStorageMock) TotalActiveBalance(root common.Hash) (uint64, bool) {
	panic("implement me")
}

func (f *ForkChoiceStorageMock) RandaoMix(blockRoot common.Hash, epoch uint64) (common.Hash, bool) {
	mix, ok := f.RandaoMixVal[blockRoot][epoch]
	return mix, ok
}

func (f *ForkChoiceStorageMock) LowestAvailableSlot() uint64 {
	if f.LowestAvailableSlotVal != nil {
		return *f.LowestAvailableSlotVal
	}
	return f.FinalizedSlotVal
}

func (f *ForkChoiceStorageMock) Participation(epoch uint64) (*solid.ParticipationBitList, bool) {
	if f.ParticipationVal == nil {
		return nil, false
	}
	p, ok := f.ParticipationVal[epoch]
	return p, ok
}

func (f *ForkChoiceStorageMock) ForkNodes() []forkchoice.ForkNode {
	return f.WeightsMock
}

func (f *ForkChoiceStorageMock) HasBlockChildAtOrAfter(blockRoot common.Hash, slot uint64) bool {
	for _, header := range f.Headers {
		if header != nil && header.ParentRoot == blockRoot && header.Slot >= slot {
			return true
		}
	}
	return false
}

func (f *ForkChoiceStorageMock) IsHeadLate(common.Hash) bool { return f.HeadLate }

func (f *ForkChoiceStorageMock) HasBlockEquivocation(slot, proposerIndex uint64, exceptRoot common.Hash) bool {
	for root, header := range f.Headers {
		if root != exceptRoot && header != nil && header.Slot == slot && header.ProposerIndex == proposerIndex {
			return true
		}
	}
	return false
}

func (f *ForkChoiceStorageMock) Synced() bool {
	return true
}

func (f *ForkChoiceStorageMock) SetSynced(synced bool) {
	panic("implement me")
}

func (f *ForkChoiceStorageMock) GetLightClientBootstrap(
	blockRoot common.Hash,
) (*cltypes.LightClientBootstrap, bool) {
	return f.LightClientBootstraps[blockRoot], f.LightClientBootstraps[blockRoot] != nil
}

func (f *ForkChoiceStorageMock) NewestLightClientFinalityUpdate() *cltypes.LightClientUpdate {
	return f.NewestLCFinalityUpdate
}

func (f *ForkChoiceStorageMock) NewestLightClientUpdate() *cltypes.LightClientUpdate {
	return f.NewestLCUpdate
}

func (f *ForkChoiceStorageMock) GetLightClientUpdates(startPeriod, endPeriod uint64) []*cltypes.LightClientUpdate {
	var updates []*cltypes.LightClientUpdate
	for period := startPeriod; period < endPeriod; period++ {
		updates = append(updates, f.LCUpdates[period])
	}
	return updates
}

func (f *ForkChoiceStorageMock) GetHeader(
	blockRoot common.Hash,
) (*cltypes.BeaconBlockHeader, bool) {
	return f.Headers[blockRoot], f.Headers[blockRoot] != nil
}

func (f *ForkChoiceStorageMock) GetBlock(
	blockRoot common.Hash,
) (*cltypes.SignedBeaconBlock, bool) {
	return f.Blocks[blockRoot], f.Blocks[blockRoot] != nil
}

func (f *ForkChoiceStorageMock) ExecutionPayloadApplyInFlight(blockRoot common.Hash) bool {
	_, ok := f.ApplyInFlightRoots[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) PayloadVotesRuleOutFull(blockRoot common.Hash) bool {
	_, ok := f.VotesRuleOutFullRoots[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) HasPendingExecutionPayloadEnvelope(blockRoot common.Hash) bool {
	f.executionPayloadMu.RLock()
	defer f.executionPayloadMu.RUnlock()
	_, ok := f.PendingEnvelopeRoots[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) RetryPendingExecutionPayloadEnvelope(ctx context.Context, blockRoot common.Hash) time.Time {
	if f.RetryPendingEnvelopeFunc != nil {
		return f.RetryPendingEnvelopeFunc(ctx, blockRoot)
	}
	return time.Time{}
}

func (f *ForkChoiceStorageMock) IsBlockInvalid(blockRoot common.Hash) bool {
	_, ok := f.InvalidBlocks[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) FailedStateTransition(blockRoot common.Hash) bool {
	_, stored := f.Headers[blockRoot]
	return f.IsBlockInvalid(blockRoot) && !stored && f.PayloadStatusByRootMap[blockRoot] != execution_client.PayloadStatusInvalidated
}

func (f *ForkChoiceStorageMock) IsPayloadProcessed(blockRoot common.Hash) bool {
	_, ok := f.ProcessedPayloads[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) HasEnvelope(blockRoot common.Hash) bool {
	if f.HasEnvelopeFunc != nil {
		return f.HasEnvelopeFunc(blockRoot)
	}
	f.envelopesMu.RLock()
	defer f.envelopesMu.RUnlock()
	_, ok := f.Envelopes[blockRoot]
	return ok
}

func (f *ForkChoiceStorageMock) RecordGossipEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) {
	f.envelopesMu.Lock()
	defer f.envelopesMu.Unlock()
	if f.GossipEnvelopes == nil {
		f.GossipEnvelopes = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
	}
	f.GossipEnvelopes[signedEnvelope.Message.BeaconBlockRoot] = signedEnvelope
}

func (f *ForkChoiceStorageMock) GetGossipEnvelope(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, bool) {
	f.envelopesMu.RLock()
	defer f.envelopesMu.RUnlock()
	signedEnvelope, ok := f.GossipEnvelopes[blockRoot]
	return signedEnvelope, ok
}

func (f *ForkChoiceStorageMock) IsEnvelopeRejected(blockRoot common.Hash) bool {
	return f.IsEnvelopeRejectedFunc != nil && f.IsEnvelopeRejectedFunc(blockRoot)
}

func (f *ForkChoiceStorageMock) ExecutionPayloadReceivedBefore(blockRoot common.Hash, deadline time.Time) bool {
	f.executionPayloadMu.RLock()
	defer f.executionPayloadMu.RUnlock()
	receivedAt, ok := f.ExecutionPayloadReceivedAt[blockRoot]
	return ok && receivedAt.Before(deadline)
}

func (f *ForkChoiceStorageMock) SetEnvelope(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) {
	f.envelopesMu.Lock()
	defer f.envelopesMu.Unlock()
	if f.Envelopes == nil {
		f.Envelopes = make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
	}
	f.Envelopes[blockRoot] = envelope
}

func (f *ForkChoiceStorageMock) DeleteEnvelope(blockRoot common.Hash) {
	f.envelopesMu.Lock()
	defer f.envelopesMu.Unlock()
	delete(f.Envelopes, blockRoot)
}

func (f *ForkChoiceStorageMock) IsPayloadVerified(blockRoot common.Hash) bool {
	if f.VerifiedPayloads == nil {
		return false
	}
	return f.VerifiedPayloads[blockRoot]
}

func (f *ForkChoiceStorageMock) ReadEnvelopeFromDisk(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if f.ReadEnvelopeFromDiskFunc != nil {
		return f.ReadEnvelopeFromDiskFunc(blockRoot)
	}
	f.envelopesMu.RLock()
	defer f.envelopesMu.RUnlock()
	return f.Envelopes[blockRoot], nil
}

func (f *ForkChoiceStorageMock) IsBlobDataAvailable(blockRoot common.Hash) bool {
	if f.IsBlobDataAvailableFn != nil {
		return f.IsBlobDataAvailableFn(blockRoot)
	}
	return true
}

func (f *ForkChoiceStorageMock) GetHeadNode() (forkchoice.ForkChoiceNode, uint64, error) {
	if f.GetHeadNodeFn != nil {
		return f.GetHeadNodeFn()
	}
	return forkchoice.ForkChoiceNode{Root: f.HeadVal, PayloadStatus: f.HeadPayloadStatusVal}, f.HeadSlotVal, nil
}

func (f *ForkChoiceStorageMock) GetHeadExecutionHash(head forkchoice.ForkChoiceNode) common.Hash {
	return f.GetEth1Hash(head.Root)
}

func (f *ForkChoiceStorageMock) LockExecutionHead(context.Context) (func(), error) {
	return func() {}, nil
}

func (f *ForkChoiceStorageMock) TryLockExecutionHead() (func(), bool) {
	return func() {}, true
}

func (f *ForkChoiceStorageMock) RecordExecutionHead(hash common.Hash, fcuErr error) {
	if forkchoice.ForkChoiceUpdateApplied(fcuErr) {
		f.lastExecutionHead.Store(hash)
	}
}

func (f *ForkChoiceStorageMock) LastExecutionHead() common.Hash {
	hash, _ := f.lastExecutionHead.Load().(common.Hash)
	return hash
}

func (f *ForkChoiceStorageMock) TryGetHeadNode() (forkchoice.ForkChoiceNode, bool) {
	if f.TryGetHeadNodeFn != nil {
		return f.TryGetHeadNodeFn()
	}
	head, _, err := f.GetHeadNode()
	return head, err == nil
}

func (f *ForkChoiceStorageMock) ShouldExtendPayload(root common.Hash) bool {
	return f.ShouldExtendPayloadVal
}

func (f *ForkChoiceStorageMock) ShouldBuildOnFull(head forkchoice.ForkChoiceNode, proposalSlot uint64) bool {
	if f.ShouldBuildOnFullVal != nil {
		return *f.ShouldBuildOnFullVal
	}
	return true
}

func (f *ForkChoiceStorageMock) GetBalances(blockRoot common.Hash) (solid.Uint64ListSSZ, error) {
	st := f.StateAtBlockRootVal[blockRoot]
	if st == nil {
		return nil, fork_graph.ErrStateNotFound
	}
	return st.Balances(), nil
}

func (f *ForkChoiceStorageMock) GetPreviousParticipationIndicies(
	blockRoot common.Hash,
) (*solid.ParticipationBitList, error) {
	panic("implement me")
}

func (f *ForkChoiceStorageMock) GetValidatorSet(
	blockRoot common.Hash,
) (*solid.ValidatorSet, error) {
	st := f.StateAtBlockRootVal[blockRoot]
	if st == nil {
		return nil, fork_graph.ErrStateNotFound
	}
	return st.ValidatorSet(), nil
}

func (f *ForkChoiceStorageMock) GetCurrentParticipationIndicies(
	blockRoot common.Hash,
) (*solid.ParticipationBitList, error) {
	panic("implement me")
}

// func (f *ForkChoiceStorageMock) OnSignedContributionAndProof(signedContribution *cltypes.SignedContributionAndProof, test bool) error {
// 	f.SyncContributionPool.AddSyncContribution(signedContribution.Message.Contribution)
// 	return nil
// }

func (f *ForkChoiceStorageMock) AddPreverifiedBlobSidecar(msg *cltypes.BlobSidecar) error {
	return nil
}

func (f *ForkChoiceStorageMock) ValidateOnAttestation(attestation *solid.Attestation) error {
	panic("implement me")
}

func (f *ForkChoiceStorageMock) ProcessAttestingIndicies(
	attestation *solid.Attestation,
	attestionIndicies []uint64,
) {
}

func (f *ForkChoiceStorageMock) IsRootOptimistic(root common.Hash) bool {
	if f.IsRootOptimisticFn != nil {
		return f.IsRootOptimisticFn(root)
	}
	return f.IsRootOptimisticVal
}

func (f *ForkChoiceStorageMock) IsNodeOptimistic(node forkchoice.ForkChoiceNode) bool {
	if f.IsNodeOptimisticFn != nil {
		return f.IsNodeOptimisticFn(node)
	}
	return f.IsRootOptimistic(node.Root)
}

func (f *ForkChoiceStorageMock) IsHeadOptimistic() bool {
	return f.IsHeadOptimisticVal
}

func (f *ForkChoiceStorageMock) SelectedHeadOptimism(root common.Hash) (bool, bool) {
	head, _, err := f.GetHeadNode()
	if err != nil || head.Root != root {
		return false, false
	}
	return f.IsNodeOptimistic(head), true
}

func (f *ForkChoiceStorageMock) GetPendingConsolidations(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingConsolidation], bool) {
	v, ok := f.PendingConsolidationsVal[blockRoot]
	return v, ok
}

func (f *ForkChoiceStorageMock) GetPendingDeposits(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingDeposit], bool) {
	v, ok := f.PendingDepositsVal[blockRoot]
	return v, ok
}

func (f *ForkChoiceStorageMock) GetPendingPartialWithdrawals(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingPartialWithdrawal], bool) {
	v, ok := f.PendingPartialWithdrawalsVal[blockRoot]
	return v, ok
}

func (f *ForkChoiceStorageMock) GetProposerLookahead(blockRoot common.Hash) (solid.Uint64VectorSSZ, bool) {
	v, ok := f.ProposerLookaheadVal[blockRoot]
	return v, ok
}

// GetRecentExecutionPayloadStatus returns the validation status of a recently validated execution payload.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStorageMock) GetRecentExecutionPayloadStatus(executionBlockHash common.Hash) (execution_client.PayloadStatus, bool) {
	status, ok := f.ExecutionPayloadStatusMap[executionBlockHash]
	return status, ok
}

func (f *ForkChoiceStorageMock) GetRecentExecutionPayloadStatusByRoot(blockRoot common.Hash) (execution_client.PayloadStatus, bool) {
	status, ok := f.PayloadStatusByRootMap[blockRoot]
	return status, ok
}

// GetExecutionPayloadGasLimit returns the gas_limit of a recently validated execution payload.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStorageMock) GetExecutionPayloadGasLimit(executionBlockHash common.Hash) (uint64, bool) {
	gasLimit, ok := f.ExecutionPayloadGasLimitMap[executionBlockHash]
	return gasLimit, ok
}

func (f *ForkChoiceStorageMock) RecordGossipExecutionPayload(executionBlockHash common.Hash, gasLimit uint64) {
	f.executionPayloadMu.Lock()
	defer f.executionPayloadMu.Unlock()
	f.GossipExecutionPayloadGasLimitMap[executionBlockHash] = gasLimit
}

func (f *ForkChoiceStorageMock) GetGossipExecutionPayloadGasLimit(executionBlockHash common.Hash) (uint64, bool) {
	f.executionPayloadMu.RLock()
	defer f.executionPayloadMu.RUnlock()
	gasLimit, ok := f.GossipExecutionPayloadGasLimitMap[executionBlockHash]
	return gasLimit, ok
}
