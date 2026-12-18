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

package services

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func TestAggregateAndProofServiceRejectsMalformedNestedInput(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	service := &aggregateAndProofServiceImpl{beaconCfg: &cfg, netCfg: aggregateTestNetworkConfig, ethClock: clockAtSlot(&cfg, 0, 0)}

	tests := []struct {
		name  string
		input *SignedAggregateAndProofForGossip
	}{
		{"nil wrapper", nil},
		{"nil signed message", &SignedAggregateAndProofForGossip{}},
		{"nil message", &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{}}},
		{"nil aggregate", &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{}}}},
		{"nil data", &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{Aggregate: &solid.Attestation{}}}}},
		{"nil aggregation bits", &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{Aggregate: &solid.Attestation{Data: &solid.AttestationData{}}}}}},
		{"nil committee bits", &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{Aggregate: &solid.Attestation{Data: &solid.AttestationData{}, AggregationBits: solid.NewBitList(0, 1)}}}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.NotPanics(t, func() {
				require.Error(t, service.ProcessMessage(context.Background(), nil, test.input))
			})
		})
	}
}

func getAggregateAndProofAndState() (*SignedAggregateAndProofForGossip, *state.CachingBeaconState) {
	_, _, s := tests.GetBellatrixRandom()
	br, _ := s.BlockRoot()
	checkpoint := s.CurrentJustifiedCheckpoint()
	a := &SignedAggregateAndProofForGossip{
		SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{
			Message: &cltypes.AggregateAndProof{
				AggregatorIndex: 141,
				// Aggregate: solid.NewAttestionFromParameters([]byte{1, 2}, solid.NewAttestionDataFromParameters(
				// 	s.Slot(),
				// 	0,
				// 	br,
				// 	checkpoint,
				// 	checkpoint,
				// ), common.Bytes96{}),
				// SelectionProof: common.Bytes96{},
				Aggregate: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{1, 1}, 2048),
					Data: &solid.AttestationData{
						Slot:            s.Slot(),
						BeaconBlockRoot: br,
						Source:          checkpoint,
						Target:          checkpoint,
					},
				},
			},
		},
	}

	a.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = s.Slot() / 32
	return a, s
}

const aggregateTestGenesisTime = 1_000_000

var aggregateTestNetworkConfig = &clparams.NetworkConfig{
	AttestationPropagationSlotRange: 32,
	MaximumGossipClockDisparity:     clparams.ConfigDurationMSec(500 * time.Millisecond),
}

func clockAtSlot(cfg *clparams.BeaconChainConfig, slot uint64, offset time.Duration) eth_clock.EthereumClock {
	now := time.Unix(int64(aggregateTestGenesisTime+cfg.SecondsPerSlot*slot), 0).Add(offset)
	return eth_clock.NewEthereumClockWithNow(aggregateTestGenesisTime, common.Hash{}, cfg, func() time.Time { return now })
}

// headSlotClock keeps the wall clock at the start of the head state's slot, as on a synced node.
func headSlotClock(cfg *clparams.BeaconChainConfig, syncedData *synced_data.SyncedDataManager) eth_clock.EthereumClock {
	return eth_clock.NewEthereumClockWithNow(aggregateTestGenesisTime, common.Hash{}, cfg, func() time.Time {
		return time.Unix(int64(aggregateTestGenesisTime+cfg.SecondsPerSlot*syncedData.HeadSlot()), 0)
	})
}

func setupAggregateAndProofTest(t *testing.T) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	return setupAggregateAndProofTestWithConfig(t, &clparams.MainnetBeaconConfig)
}

func TestAggregateAndProofServiceUnsynced(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, _ := getAggregateAndProofAndState()

	aggService, _, _ := setupAggregateAndProofTest(t)
	require.Error(t, aggService.ProcessMessage(context.Background(), nil, agg))
}

func TestAggregateAndProofServiceHighSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = 9998898

	aggService, sd, _ := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	require.Error(t, aggService.ProcessMessage(context.Background(), nil, agg))
}

func TestAggregateAndProofServiceBadEpoch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = 0

	aggService, sd, _ := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	require.Error(t, aggService.ProcessMessage(context.Background(), nil, agg))
}

func TestAggregateAndProofServiceNotAncestor(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	require.Error(t, aggService.ProcessMessage(context.Background(), nil, agg))
}

func TestAggregateAndProofServiceNoHeader(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	require.Error(t, aggService.ProcessMessage(context.Background(), nil, agg))
}

func TestAggregateAndProofInvalidEpoch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = 999999
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorContains(t, err, "invalid target epoch in aggregate and proof")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofInvalidCommittee(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	agg.SignedAggregateAndProof.Message.AggregatorIndex = 12453224
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorContains(t, err, "committee index not in committee")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofRejectsCommitteeRangeBeforeFinalizedAncestor(t *testing.T) {
	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	data.CommitteeIndex = s.CommitteeCount(data.Target.Epoch)
	fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: common.Hash{0xff}}

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.EqualError(t, err, "invalid committee index in aggregate and proof")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofAllowsNextEpochWhenForkchoiceHasSeenIt(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()
	nextEpochSlot := s.Slot() + clparams.MainnetBeaconConfig.SlotsPerEpoch
	nextEpoch := nextEpochSlot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = nextEpochSlot
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Source.Epoch = nextEpoch - 1
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = nextEpoch

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	aggService.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(&clparams.MainnetBeaconConfig, nextEpochSlot, -400*time.Millisecond)
	require.NoError(t, sd.OnHeadState(s))
	fcu.HighestSeenVal = nextEpochSlot
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[nextEpochSlot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	committee, err := s.GetBeaconCommitee(nextEpochSlot, agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	agg.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committee[0])

	err = aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

func TestAggregateAndProofAllowsEpochReachedByClockBeforeItsFirstBlock(t *testing.T) {
	tests := []struct {
		name       string
		epochDelta uint64
	}{
		{name: "next epoch", epochDelta: 1},
		{name: "head epoch + 2 with no later block seen", epochDelta: 2},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			agg, s := getAggregateAndProofAndState()
			slot := s.Slot() + test.epochDelta*clparams.MainnetBeaconConfig.SlotsPerEpoch
			epoch := slot / clparams.MainnetBeaconConfig.SlotsPerEpoch
			agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = slot
			agg.SignedAggregateAndProof.Message.Aggregate.Data.Source.Epoch = epoch - 1
			agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = epoch

			aggService, sd, fcu := setupAggregateAndProofTest(t)
			require.NoError(t, sd.OnHeadState(s))
			fcu.HighestSeenVal = s.Slot()
			fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
			fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
			fcu.Ancestors[slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
			fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
			committee, err := s.GetBeaconCommitee(slot, agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex)
			require.NoError(t, err)
			require.NotEmpty(t, committee)
			agg.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committee[0])

			aggService.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(&clparams.MainnetBeaconConfig, slot, 0)

			require.NoError(t, aggService.ProcessMessage(context.Background(), nil, agg))
		})
	}
}

// The shared gossip window admits an aggregate for the first slot of the next epoch within the clock disparity,
// so the epoch range counts the admitted slot even before fork choice has seen the next-epoch block.
func TestAggregateAndProofAcceptsNextEpochBeforeForkchoiceHasSeenIt(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()
	nextEpochSlot := s.Slot() + clparams.MainnetBeaconConfig.SlotsPerEpoch
	nextEpoch := nextEpochSlot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = nextEpochSlot
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Source.Epoch = nextEpoch - 1
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = nextEpoch

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	aggService.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(&clparams.MainnetBeaconConfig, nextEpochSlot, -400*time.Millisecond)
	require.NoError(t, sd.OnHeadState(s))
	fcu.HighestSeenVal = s.Slot()
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[nextEpochSlot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	committee, err := s.GetBeaconCommitee(nextEpochSlot, agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	agg.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committee[0])

	err = aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

func TestAggregateAndProofRejectsBeyondNextEpochDespiteForkchoiceHavingSeenIt(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()
	beyondNextEpochSlot := s.Slot() + 2*clparams.MainnetBeaconConfig.SlotsPerEpoch
	beyondNextEpoch := beyondNextEpochSlot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot = beyondNextEpochSlot
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Source.Epoch = beyondNextEpoch - 1
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = beyondNextEpoch

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	aggService.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(&clparams.MainnetBeaconConfig, beyondNextEpochSlot, -400*time.Millisecond)
	require.NoError(t, sd.OnHeadState(s))
	fcu.HighestSeenVal = beyondNextEpochSlot

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "epoch outside validation range")
}

func TestAggregateAndProofAncestorMissing(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorContains(t, err, "invalid target block")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofAlreadySeenBeforeTargetAncestor(t *testing.T) {
	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	message := agg.SignedAggregateAndProof.Message
	require.NoError(t, aggService.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.admitRoot(seenAggregateIndex{
		epoch: message.Aggregate.Data.Target.Epoch,
		index: message.AggregatorIndex,
	}, common.Hash{0x81}))

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
}

func TestAggregateAndProofSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	agg, s := getAggregateAndProofAndState()

	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	require.NoError(t, aggService.ProcessMessage(t.Context(), nil, agg))
}

type captureAttestingIndicesForkChoice struct {
	*mock_services.ForkChoiceStorageMock
	attestingIndices []uint64
}

func (f *captureAttestingIndicesForkChoice) ProcessAttestingIndicies(_ *solid.Attestation, indices []uint64) {
	f.attestingIndices = append([]uint64(nil), indices...)
}

func targetCommitteeOutsideHead(t *testing.T, s *state.CachingBeaconState, committee []uint32, count int) []uint32 {
	t.Helper()
	target := make([]uint32, 0, count)
	for index := range s.ValidatorLength() {
		if !slices.Contains(committee, uint32(index)) {
			target = append(target, uint32(index))
			if len(target) == count {
				return target
			}
		}
	}
	t.Fatalf("only found %d validators outside the head committee", len(target))
	return nil
}

func prepareTargetShufflingAggregate(
	t *testing.T,
	s *state.CachingBeaconState,
	fc *mock_services.ForkChoiceStorageMock,
	aggregate *SignedAggregateAndProofForGossip,
	targetCommittee []uint32,
	includeHeader bool,
) {
	t.Helper()
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return true, nil })
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	epoch := data.Slot / clparams.MainnetBeaconConfig.SlotsPerEpoch
	expectedCommitteeIndex := data.CommitteeIndex
	if committeeBits := aggregate.SignedAggregateAndProof.Message.Aggregate.CommitteeBits; committeeBits != nil {
		indices := committeeBits.GetOnIndices()
		require.Len(t, indices, 1)
		expectedCommitteeIndex = uint64(indices[0])
	}
	fc.HeadLacksTargetShuffling = true
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		require.Equal(t, data.Target, target)
		require.Equal(t, data.Slot, slot)
		require.Equal(t, expectedCommitteeIndex, committeeIndex)
		return targetCommittee, s.CommitteeCount(epoch), nil
	}
	fc.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fc.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fc.Ancestors[epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	if includeHeader {
		fc.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	}
}

func TestAggregateAndProofUsesTargetShuffling(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	require.NotEmpty(t, headCommittee)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	var callOrder []string
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		callOrder = append(callOrder, "bls")
		return true, nil
	})
	targetCommitteeFn := fc.TargetBeaconCommitteeFn
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error) {
		require.Equal(t, []string{"bls"}, callOrder)
		callOrder = append(callOrder, "target")
		return targetCommitteeFn(target, slot, committeeIndex, claimBuild)
	}
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)
	aggregate.ImmediateProcess = true
	for i := range 256 {
		aggregate.SignedAggregateAndProof.Message.SelectionProof[0] = byte(i)
		if state.IsAggregator(&clparams.MainnetBeaconConfig, uint64(len(targetCommittee)), aggregate.SignedAggregateAndProof.Message.SelectionProof) {
			break
		}
	}
	capture := &captureAttestingIndicesForkChoice{ForkChoiceStorageMock: fc}
	service.(*aggregateAndProofServiceImpl).forkchoiceStore = capture

	require.NoError(t, service.ProcessMessage(context.Background(), nil, aggregate))
	wantAttesters := make([]uint64, len(targetCommittee))
	for i, member := range targetCommittee {
		wantAttesters[i] = uint64(member)
	}
	require.Equal(t, wantAttesters, capture.attestingIndices)
	require.Equal(t, []string{"bls", "target", "bls"}, callOrder)
}

func TestAggregateAndProofFutureBlockVoteOptIn(t *testing.T) {
	for _, mode := range []string{"observer", "fcr"} {
		for _, offset := range []int{-1, 0, 1} {
			t.Run(fmt.Sprintf("%s/offset=%d", mode, offset), func(t *testing.T) {
				aggregate, s := getAggregateAndProofAndState()
				service, sd, fc := setupAggregateAndProofTest(t)
				impl := service.(*aggregateAndProofServiceImpl)
				impl.test = false
				impl.enableFastConfirmation = mode == "fcr"

				require.NoError(t, sd.OnHeadState(s))
				data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
				committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
				require.NoError(t, err)
				prepareTargetShufflingAggregate(t, s, fc, aggregate, committee, true)
				fc.Headers[data.BeaconBlockRoot].Slot = uint64(int(data.Slot) + offset)
				capture := &captureAttestingIndicesForkChoice{ForkChoiceStorageMock: fc}
				impl.forkchoiceStore = capture
				require.NoError(t, service.ProcessMessage(t.Context(), nil, aggregate))
				require.NoError(t, impl.batchSignatureVerifier.FlushAttestations(t.Context()))
				require.Equal(t, 1, impl.opPool.AttestationsPool.Len())
				if mode == "fcr" && offset > 0 {
					require.Empty(t, capture.attestingIndices)
				} else {
					require.NotEmpty(t, capture.attestingIndices)
				}
			})
		}
	}
}

func TestAggregateAndProofRejectsInvalidSignatureBeforeTargetShuffling(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	targetCalls := 0
	targetCommitteeFn := fc.TargetBeaconCommitteeFn
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error) {
		targetCalls++
		return targetCommitteeFn(target, slot, committeeIndex, claimBuild)
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return false, nil })
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrInvalidBlsSignature)
	require.NotErrorIs(t, err, ErrIgnore)
	require.Zero(t, targetCalls)
}

func TestAggregateAndProofAlreadySeenBeforeTargetShuffling(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	targetCalls := 0
	targetCommitteeFn := fc.TargetBeaconCommitteeFn
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error) {
		targetCalls++
		return targetCommitteeFn(target, slot, committeeIndex, claimBuild)
	}
	aggregatorIndex := uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = aggregatorIndex
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)
	aggregate.ImmediateProcess = true
	aggregateRoot, err := aggregate.SignedAggregateAndProof.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, service.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.admitRoot(seenAggregateIndex{
		epoch: data.Target.Epoch,
		index: aggregatorIndex,
	}, aggregateRoot))

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
	require.Zero(t, targetCalls)
}

func TestAggregateAndProofBuildsUncachedTargetOncePerAggregatorAndEpoch(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	builds := 0
	fc.TargetBeaconCommitteeFn = cachingTargetBeaconCommittee(targetCommittee, s.CommitteeCount(data.Target.Epoch), &builds)
	secondBlockRoot, secondTargetRoot := common.Hash{0x83}, common.Hash{0x84}
	fc.Headers[secondBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	targetSlot := data.Target.Epoch * clparams.MainnetBeaconConfig.SlotsPerEpoch
	fc.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
		if root == secondBlockRoot && slot == targetSlot {
			return forkchoice.ForkChoiceNode{Root: secondTargetRoot}
		}
		return fc.Ancestors[slot]
	}
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b1111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorContains(t, err, "aggregation bits length")
	require.NotErrorIs(t, err, ErrIgnore)

	data.BeaconBlockRoot, data.Target.Root = secondBlockRoot, secondTargetRoot
	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, 1, builds)
}

func TestAggregateAndProofRejectsAggregatorOutsideTargetCommittee(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	require.NotEmpty(t, headCommittee)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(headCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorContains(t, err, "committee index not in committee")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofRejectsAggregatorIndexAliasingCommitteeMember(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	fc.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fc.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fc.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = 1<<32 + uint64(committee[0])

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorContains(t, err, "committee index not in committee")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofElectraUsesCommitteeBitsIndexForTargetShuffling(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	cfg.TargetCommitteeSize = 1
	aggregate, fixtureState := getAggregateAndProofAndStateForVersion(t, clparams.ElectraVersion)
	encodedState, err := fixtureState.EncodeSSZ(nil)
	require.NoError(t, err)
	s := state.New(&cfg)
	require.NoError(t, s.DecodeSSZ(encodedState, int(clparams.BellatrixVersion)))
	committeeBits := solid.NewBitVector(64)
	require.NoError(t, committeeBits.SetBitAt(1, true))
	aggregate.SignedAggregateAndProof.Message.Aggregate.CommitteeBits = committeeBits
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	require.Zero(t, data.CommitteeIndex)
	require.Greater(t, s.CommitteeCount(data.Target.Epoch), uint64(1))

	service, syncedDataManager, fc := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	headCommittee, err := s.GetBeaconCommitee(data.Slot, 1)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, aggregate))
}

func TestAggregateAndProofBuildsVotedBlockTargetBeforeRejectingMessageTarget(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	aggregate, s := getAggregateAndProofAndStateForVersion(t, clparams.ElectraVersion)
	service, syncedDataManager, fc := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	committeeIndex := uint64(aggregate.SignedAggregateAndProof.Message.Aggregate.CommitteeBits.GetOnIndices()[0])
	headCommittee, err := s.GetBeaconCommitee(data.Slot, committeeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	derivedRoot := common.Hash{0x82}
	fc.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
		if root == data.BeaconBlockRoot && slot == data.Target.Epoch*cfg.SlotsPerEpoch {
			return forkchoice.ForkChoiceNode{Root: derivedRoot}
		}
		return fc.Ancestors[slot]
	}
	var gotTarget solid.Checkpoint
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, gotCommitteeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		gotTarget = target
		require.Equal(t, data.Slot, slot)
		require.Equal(t, committeeIndex, gotCommitteeIndex)
		return targetCommittee, s.CommitteeCount(data.Target.Epoch), nil
	}
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.Equal(t, solid.Checkpoint{Epoch: data.Target.Epoch, Root: derivedRoot}, gotTarget)
	require.ErrorContains(t, err, "invalid target block")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofUnseenBlockIsIgnoredBeforeCommitteeRange(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	data.CommitteeIndex = s.CommitteeCount(data.Target.Epoch)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, nil, false)

	err := service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofIgnoresUnknownVotedBlockTargetAncestor(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	targetCalls := 0
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		targetCalls++
		require.Equal(t, data.Target, target)
		require.Equal(t, data.Slot, slot)
		require.Equal(t, data.CommitteeIndex, committeeIndex)
		return nil, 0, errors.New("target state unavailable")
	}
	delete(fc.Ancestors, data.Target.Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch)
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, []int{0, 0}, []int{blsCalls, targetCalls})
}

func TestAggregateAndProofIgnoresUnavailableTargetCheckpointState(t *testing.T) {
	aggregate, s := getAggregateAndProofAndState()
	service, syncedDataManager, fc := setupAggregateAndProofTest(t)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	data := aggregate.SignedAggregateAndProof.Message.Aggregate.Data
	headCommittee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	targetCommittee := targetCommitteeOutsideHead(t, s, headCommittee, 2)
	prepareTargetShufflingAggregate(t, s, fc, aggregate, targetCommittee, true)
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	targetCalls := 0
	fc.TargetBeaconCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		targetCalls++
		require.Equal(t, data.Target, target)
		require.Equal(t, data.Slot, slot)
		require.Equal(t, data.CommitteeIndex, committeeIndex)
		return nil, 0, errors.New("target state unavailable")
	}
	aggregate.SignedAggregateAndProof.Message.AggregatorIndex = uint64(targetCommittee[0])
	aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b111}, 2048)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, []int{1, 1}, []int{blsCalls, targetCalls})
}

func TestAggregateAndProofGossipDoesNotAcceptBeforeBLSVerification(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return false, nil
	})

	agg, s := getAggregateAndProofAndState()
	setValidAggregateSelectionProof(t, &clparams.MainnetBeaconConfig, agg, s)

	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	forkchoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	forkchoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	forkchoiceMock.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	forkchoiceMock.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}

	err := service.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrInvalidBlsSignature)
}

func TestAggregateAndProofImmediateRetryReturnsAlreadySeenOnlyForSameAggregate(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})

	cfg := clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	service, _ := setupValidAggregateGossipMessage(t, &cfg, agg, s, cfg.GetCurrentStateVersion(epoch))
	digest, err := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg).ComputeForkDigest(epoch)
	require.NoError(t, err)
	agg.ImmediateProcess = true
	agg.TopicForkDigest = &digest

	require.NoError(t, service.ProcessMessage(context.Background(), nil, agg))
	err = service.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
	require.Contains(t, err.Error(), "ignore")

	differentSignedAggregate := *agg.SignedAggregateAndProof
	differentSignedAggregate.Signature[0] ^= 1
	differentAggregate := *agg
	differentAggregate.SignedAggregateAndProof = &differentSignedAggregate
	err = service.ProcessMessage(context.Background(), nil, &differentAggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)
}

// Mainnet can have MAX_COMMITTEES_PER_SLOT * TARGET_AGGREGATORS_PER_COMMITTEE aggregators per slot. An aggregator seen
// early in the epoch must stay seen after every other aggregator of the epoch has been recorded.
func TestAggregateAndProofAggregatorStaysSeenForTheWholeEpoch(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})

	cfg := clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	service, _ := setupValidAggregateGossipMessage(t, &cfg, agg, s, cfg.GetCurrentStateVersion(epoch))
	agg.ImmediateProcess = true
	require.NoError(t, service.ProcessMessage(context.Background(), nil, agg))

	seen := service.(*aggregateAndProofServiceImpl).seenAggreatorIndexes
	aggregators := (cfg.SlotsPerEpoch - 1) * cfg.MaxCommitteesPerSlot * cfg.TargetAggregatorsPerCommittee
	for index := range aggregators {
		require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: epoch, index: 1_000_000 + index}, common.Hash{}))
	}

	differentSignedAggregate := *agg.SignedAggregateAndProof
	differentSignedAggregate.Signature[0] ^= 1
	differentAggregate := *agg
	differentAggregate.SignedAggregateAndProof = &differentSignedAggregate
	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, &differentAggregate), ErrAggregatorAlreadyKnown)
}

// On the minimal preset before Deneb the gossip slot window spans six epochs, so seenAggregators keeps epochs 9 to 14.
func TestSeenAggregatorsKeepEveryEpochTheValidationRangeAdmits(t *testing.T) {
	minimal := clparams.MainnetBeaconConfig
	minimal.SlotsPerEpoch = 8
	seen := newSeenAggregators(validatorVoteEpochs(&minimal, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{1}))
	err := seen.admitRoot(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{2})
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.ErrorIs(t, seen.admitRoot(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{1}), ErrAggregatorAlreadySeen)
	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 14, index: 1}, common.Hash{3}))

	_, ok := seen.peek(seenAggregateIndex{epoch: 9, index: 8})
	require.False(t, ok)

	root, ok := seen.peek(seenAggregateIndex{epoch: 9, index: 7})
	require.True(t, ok)
	require.Equal(t, common.Hash{1}, root)

	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 15, index: 1}, common.Hash{4}))
	require.Len(t, seen.byEpoch, 2)
	root, ok = seen.peek(seenAggregateIndex{epoch: 9, index: 8})
	require.True(t, ok)
	require.Zero(t, root)
	require.ErrorIs(t, seen.admitRoot(seenAggregateIndex{epoch: 9, index: 8}, common.Hash{5}), ErrAggregatorAlreadyKnown)
	require.Len(t, seen.byEpoch, 2)
}

func TestSeenAggregatorsKeepThreeEpochsOnMainnet(t *testing.T) {
	seen := newSeenAggregators(validatorVoteEpochs(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{1}))
	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 11, index: 1}, common.Hash{2}))
	root, ok := seen.peek(seenAggregateIndex{epoch: 9, index: 8})
	require.False(t, ok)
	require.Zero(t, root)
	require.NoError(t, seen.admitRoot(seenAggregateIndex{epoch: 12, index: 1}, common.Hash{3}))
	require.Len(t, seen.byEpoch, 2)
	root, ok = seen.peek(seenAggregateIndex{epoch: 9, index: 7})
	require.True(t, ok)
	require.Zero(t, root)
}

func setValidAggregateSelectionProof(t *testing.T, cfg *clparams.BeaconChainConfig, agg *SignedAggregateAndProofForGossip, s *state.CachingBeaconState) {
	t.Helper()
	committee, err := s.GetBeaconCommitee(
		agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot,
		agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex,
	)
	require.NoError(t, err)
	for i := range 256 {
		agg.SignedAggregateAndProof.Message.SelectionProof[0] = byte(i)
		if state.IsAggregator(cfg, uint64(len(committee)), agg.SignedAggregateAndProof.Message.SelectionProof) {
			return
		}
	}
	t.Fatal("no valid selection proof found")
}

func TestSyncMapRangeDeadlock(t *testing.T) {
	var m sync.Map
	m.Store(1, 1)
	m.Store(2, 2)
	m.Store(3, 3)

	m.Range(func(key, value any) bool {
		m.Store(4, 5)
		return true
	})
}

// getAggregateAndProofAndStateForVersion creates test data for a specific version.
// For Electra+, it sets up CommitteeBits properly.
func getAggregateAndProofAndStateForVersion(t *testing.T, version clparams.StateVersion) (*SignedAggregateAndProofForGossip, *state.CachingBeaconState) {
	_, _, s := tests.GetBellatrixRandom()
	br, _ := s.BlockRoot()
	checkpoint := s.CurrentJustifiedCheckpoint()

	a := &SignedAggregateAndProofForGossip{
		SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{
			Message: &cltypes.AggregateAndProof{
				AggregatorIndex: 141,
				Aggregate: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{1, 1}, 2048),
					Data: &solid.AttestationData{
						Slot:            s.Slot(),
						BeaconBlockRoot: br,
						Source:          checkpoint,
						Target:          checkpoint,
					},
				},
			},
		},
	}

	// For Electra+, set up CommitteeBits with exactly one bit set
	if version >= clparams.ElectraVersion {
		committeeBits := solid.NewBitVector(64)
		require.NoError(t, committeeBits.SetBitAt(0, true)) // Set committee index 0
		a.SignedAggregateAndProof.Message.Aggregate.CommitteeBits = committeeBits
	}

	a.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = s.Slot() / 32
	return a, s
}

// setupAggregateAndProofTestWithConfig creates a test setup with custom config
func setupAggregateAndProofTestWithConfig(t *testing.T, cfg *clparams.BeaconChainConfig) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	return setupAggregateAndProofTestWithVerifier(t, cfg, nil)
}

// setupAggregateAndProofTestWithVerifier starts its own verifier when none is given.
func setupAggregateAndProofTestWithVerifier(t *testing.T, cfg *clparams.BeaconChainConfig, batchSignatureVerifier *BatchSignatureVerifier) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	ctx, cn := context.WithCancel(context.Background())
	cn()
	syncedDataManager := synced_data.NewSyncedDataManager(cfg, true)
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	p := pool.OperationsPool{}
	p.AttestationsPool = pool.NewOperationPool[common.Bytes96, *solid.Attestation](100, "test")
	if batchSignatureVerifier == nil {
		verifierCtx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		batchSignatureVerifier = NewBatchSignatureVerifier(verifierCtx, nil)
		go batchSignatureVerifier.Start()
	}
	clock := headSlotClock(cfg, syncedDataManager)
	blockService := NewAggregateAndProofService(ctx, syncedDataManager, forkchoiceMock, clock, cfg, aggregateTestNetworkConfig, p, true, batchSignatureVerifier, false)
	return blockService, syncedDataManager, forkchoiceMock
}

func setupAggregateAndProofGossipTestWithConfig(t *testing.T, cfg *clparams.BeaconChainConfig) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	return setupAggregateAndProofGossipTestWithVerifier(t, cfg, nil)
}

func setupAggregateAndProofGossipTestWithVerifier(t *testing.T, cfg *clparams.BeaconChainConfig, verifier *BatchSignatureVerifier) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofTestWithVerifier(t, cfg, verifier)
	serviceImpl := service.(*aggregateAndProofServiceImpl)
	serviceImpl.test = false
	return service, syncedDataManager, forkchoiceMock
}

func setupValidAggregateGossipMessage(
	t *testing.T,
	cfg *clparams.BeaconChainConfig,
	agg *SignedAggregateAndProofForGossip,
	s *state.CachingBeaconState,
	encodingVersion clparams.StateVersion,
) (AggregateAndProofService, []byte) {
	return setupValidAggregateGossipMessageWithVerifier(t, cfg, agg, s, encodingVersion, nil)
}

func setupValidAggregateGossipMessageWithVerifier(
	t *testing.T,
	cfg *clparams.BeaconChainConfig,
	agg *SignedAggregateAndProofForGossip,
	s *state.CachingBeaconState,
	encodingVersion clparams.StateVersion,
	verifier *BatchSignatureVerifier,
) (AggregateAndProofService, []byte) {
	t.Helper()
	setValidAggregateSelectionProof(t, cfg, agg, s)
	agg.SignedAggregateAndProof.SetVersion(encodingVersion)
	encoded, err := agg.SignedAggregateAndProof.EncodeSSZ(nil)
	require.NoError(t, err)

	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofGossipTestWithVerifier(t, cfg, verifier)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	forkchoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	forkchoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	forkchoiceMock.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	forkchoiceMock.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	return service, encoded
}

func TestAggregateAndProofGossipNewForkAggregateOnOldForkTopicNotAccepted(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)
	aggregateEpoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	require.Positive(t, aggregateEpoch)
	cfg.GloasForkEpoch = aggregateEpoch
	service, encoded := setupValidAggregateGossipMessage(t, &cfg, agg, s, clparams.GloasVersion)

	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	oldDigest, err := clock.ComputeForkDigest(aggregateEpoch - 1)
	require.NoError(t, err)
	message, err := service.DecodeGossipMessage("peer", encoded, clparams.FuluVersion)
	require.NoError(t, err)
	message.SetTopicForkDigest(oldDigest)

	err = service.ProcessMessage(context.Background(), nil, message)
	require.ErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofGossipRejectsDifferentBPOForkDigest(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = cfg.FarFutureEpoch

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.FuluVersion)
	aggregateEpoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	require.Positive(t, aggregateEpoch)
	cfg.BlobSchedule = []clparams.BlobParameters{
		{Epoch: aggregateEpoch - 1, MaxBlobsPerBlock: 15},
		{Epoch: aggregateEpoch, MaxBlobsPerBlock: 21},
	}
	service, encoded := setupValidAggregateGossipMessage(t, &cfg, agg, s, clparams.FuluVersion)

	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	oldDigest, err := clock.ComputeForkDigest(aggregateEpoch - 1)
	require.NoError(t, err)
	messageDigest, err := clock.ComputeForkDigest(aggregateEpoch)
	require.NoError(t, err)
	require.NotEqual(t, oldDigest, messageDigest)

	oldTopicMessage, err := service.DecodeGossipMessage("peer", encoded, clparams.FuluVersion)
	require.NoError(t, err)
	oldTopicMessage.SetTopicForkDigest(oldDigest)
	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, oldTopicMessage), ErrIgnore)

	matchingTopicMessage, err := service.DecodeGossipMessage("peer", encoded, clparams.FuluVersion)
	require.NoError(t, err)
	matchingTopicMessage.SetTopicForkDigest(messageDigest)
	require.NoError(t, service.ProcessMessage(context.Background(), nil, matchingTopicMessage))
}

func TestAggregateAndProofGossipPreForkAggregateOnPostForkTopicNotAccepted(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})

	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.FuluVersion)
	aggregateEpoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	cfg.GloasForkEpoch = aggregateEpoch + 1
	setValidAggregateSelectionProof(t, &cfg, agg, s)
	agg.SignedAggregateAndProof.SetVersion(clparams.FuluVersion)
	encoded, err := agg.SignedAggregateAndProof.EncodeSSZ(nil)
	require.NoError(t, err)

	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofGossipTestWithConfig(t, &cfg)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	forkchoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	forkchoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	forkchoiceMock.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}
	forkchoiceMock.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}

	gloasMessage, err := service.DecodeGossipMessage("peer", encoded, clparams.GloasVersion)
	require.NoError(t, err)
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(aggregateEpoch + 1)
	require.NoError(t, err)
	gloasMessage.SetTopicForkDigest(gloasDigest)
	err = service.ProcessMessage(context.Background(), nil, gloasMessage)
	require.ErrorIs(t, err, ErrIgnore)

	fuluMessage, err := service.DecodeGossipMessage("peer", encoded, clparams.FuluVersion)
	require.NoError(t, err)
	fuluDigest, err := clock.ComputeForkDigest(aggregateEpoch)
	require.NoError(t, err)
	fuluMessage.SetTopicForkDigest(fuluDigest)
	require.NoError(t, service.ProcessMessage(context.Background(), nil, fuluMessage))
}

// TestAggregateAndProofGloasRejectIndexGte2 tests that GLOAS rejects aggregate.data.index >= 2
func TestAggregateAndProofGloasRejectIndexGte2(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0 so any slot is GLOAS
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 2 (invalid for GLOAS, must be < 2)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 2

	aggService, sd, _ := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "must be < 2")
}

// TestAggregateAndProofGloasRejectIndexNot0WhenSlotsMatch tests that GLOAS rejects
// aggregate.data.index != 0 when block.slot == aggregate.data.slot
// Per spec: [REJECT] aggregate.data.index == 0 if block.slot == aggregate.data.slot
// This means: when same slot, index MUST be 0
func TestAggregateAndProofGloasRejectIndexNot0WhenSlotsMatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 1 (will be rejected if slots match, must be 0)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}

	// Set the block header with same slot as aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot, // Same slot as aggregate
	}

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "must be 0 when block.slot == aggregate.data.slot")
}

// TestAggregateAndProofGloasAllowIndex0WhenSlotsDiffer tests that GLOAS allows
// aggregate.data.index == 0 when block.slot != aggregate.data.slot
func TestAggregateAndProofGloasAllowIndex0WhenSlotsDiffer(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 0 (allowed when slots differ - signals payload not present)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 0

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}

	// Set the block header with DIFFERENT slot than aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot, // Different slot from aggregate
	}

	// Should pass (index=0 is allowed when slots differ)
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

// TestAggregateAndProofGloasAllowIndex1WhenSlotsDiffer tests that GLOAS allows
// aggregate.data.index == 1 when block.slot != aggregate.data.slot AND envelope exists
func TestAggregateAndProofGloasAllowIndex1WhenSlotsDiffer(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 1 (allowed when slots differ - signals payload present)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}

	// Set the block header with DIFFERENT slot than aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1
	blockRoot := agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot, // Different slot from aggregate
	}

	// Set envelope as seen/validated (required for index=1)
	fcu.SetEnvelope(blockRoot, &cltypes.SignedExecutionPayloadEnvelope{})
	fcu.VerifiedPayloads = map[common.Hash]bool{blockRoot: true}

	// Should pass (index=1 is allowed when slots differ and envelope exists)
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

// TestAggregateAndProofGloasAllowIndex0WhenSlotsMatch tests that GLOAS allows
// aggregate.data.index == 0 when block.slot == aggregate.data.slot
// Per spec: [REJECT] aggregate.data.index == 0 if block.slot == aggregate.data.slot
// This means: when same slot, index MUST be 0 (index=0 is allowed/required)
func TestAggregateAndProofGloasAllowIndex0WhenSlotsMatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set aggregate.data.CommitteeIndex to 0 (required when slots match)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 0

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}

	// Set the block header with SAME slot as aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot,
	}

	// Should pass (index=0 is required when slots match)
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

// TestAggregateAndProofGloasIgnoreIndex1NoEnvelope tests that GLOAS ignores
// aggregate.data.index == 1 when the execution payload has not been verified.
func TestAggregateAndProofGloasIgnoreIndex1NoEnvelope(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 1 (payload present attestation)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}

	// Set the block header with DIFFERENT slot than aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot,
	}

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "execution payload not verified")
}

func TestAggregateAndProofGloasIgnoreIndex1EnvelopeNotVerified(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1
	blockRoot := agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1,
	}
	fcu.SetEnvelope(blockRoot, &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: blockRoot,
			Payload:         &cltypes.Eth1Block{BlockHash: common.HexToHash("0x1234")},
		},
	})
	fcu.VerifiedPayloads = map[common.Hash]bool{blockRoot: false}
	fcu.ExecutionPayloadStatusMap[common.HexToHash("0x1234")] = execution_client.PayloadStatusInvalidated

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "execution payload not verified")
}

func TestAggregateAndProofGloasRejectIndex1InvalidPayload(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1
	blockRoot := agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot
	execHash := common.HexToHash("0x1234")

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1,
	}
	fcu.SetEnvelope(blockRoot, &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: blockRoot,
			Payload:         &cltypes.Eth1Block{BlockHash: execHash},
		},
	})
	fcu.VerifiedPayloads = map[common.Hash]bool{blockRoot: false}
	fcu.PayloadStatusByRootMap[blockRoot] = execution_client.PayloadStatusInvalidated

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "execution payload is invalid")
}

// TestAggregateAndProofGloasIndex0NoEnvelopeOk tests that GLOAS does NOT require
// an envelope when index=0 (beacon block attestation, not payload attestation).
func TestAggregateAndProofGloasIndex0NoEnvelopeOk(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with all forks at epoch 0
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0

	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)

	// Set CommitteeIndex to 0 (beacon block attestation — no envelope required)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 0

	aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, sd.OnHeadState(s))
	fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*32] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	fcu.Ancestors[agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{Root: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root}

	// Set the block header with DIFFERENT slot than aggregate.data.slot
	blockSlot := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot - 1
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{
		Slot: blockSlot,
	}

	// No envelope set — should still pass for index=0
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.NoError(t, err)
}

// TestAggregateAndProofElectraRejectIndexNot0 tests that Electra/Fulu still rejects index != 0
func TestAggregateAndProofElectraRejectIndexNot0(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Create a config with Electra fork but GLOAS far in the future
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 999999 // Far in the future, so we stay in Fulu

	// The REJECT comes before the slot checks in the spec, so an aggregate outside the gossip window is rejected too.
	for _, slotDelta := range []uint64{0, 2} {
		agg, s := getAggregateAndProofAndStateForVersion(t, clparams.ElectraVersion)

		// Set CommitteeIndex to 1 (invalid for Electra/Fulu, must be 0)
		agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1
		agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot += slotDelta

		aggService, sd, _ := setupAggregateAndProofTestWithConfig(t, &cfg)
		require.NoError(t, sd.OnHeadState(s))
		impl := aggService.(*aggregateAndProofServiceImpl)
		require.Equal(t, slotDelta == 0, inGossipSlotWindow(&cfg, impl.netCfg, impl.ethClock, s.Slot()+slotDelta))

		err := aggService.ProcessMessage(context.Background(), nil, agg)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrIgnore)
		require.Contains(t, err.Error(), "invalid committee_index in aggregate and proof")
	}
}

func aggregationBitsWithLength(length int, trailingSet bool, limit int) *solid.BitList {
	encoded := make([]byte, length/8+1)
	encoded[0] = 1
	if trailingSet {
		encoded[(length-1)/8] |= 1 << uint((length-1)%8)
	}
	encoded[length/8] |= 1 << uint(length%8)
	return solid.BitlistFromBytes(encoded, limit)
}

func TestAggregateAndProofRejectsAggregationBitsLengthMismatch(t *testing.T) {
	_, _, fixtureState := tests.GetElectraRandom()
	encodedState, err := fixtureState.EncodeSSZ(nil)
	require.NoError(t, err)

	forks := []struct {
		name    string
		version clparams.StateVersion
	}{
		{name: "Electra", version: clparams.ElectraVersion},
		{name: "Fulu", version: clparams.FuluVersion},
		{name: "Gloas", version: clparams.GloasVersion},
	}
	testCases := []struct {
		name               string
		lengthDelta        int
		trailingSet        bool
		wantError          bool
		wantLengthMismatch bool
	}{
		{name: "n-1 bits", lengthDelta: -1, wantError: true},
		{name: "n bits"},
		{name: "n+1 bits trailing unset", lengthDelta: 1, wantError: true, wantLengthMismatch: true},
		{name: "n+1 bits trailing set", lengthDelta: 1, trailingSet: true, wantError: true, wantLengthMismatch: true},
	}

	for _, fork := range forks {
		t.Run(fork.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch = 0
			cfg.BellatrixForkEpoch = 0
			cfg.CapellaForkEpoch = 0
			cfg.DenebForkEpoch = 0
			cfg.ElectraForkEpoch = 0
			cfg.FuluForkEpoch = cfg.FarFutureEpoch
			cfg.GloasForkEpoch = cfg.FarFutureEpoch
			if fork.version >= clparams.FuluVersion {
				cfg.FuluForkEpoch = 0
			}
			if fork.version >= clparams.GloasVersion {
				cfg.GloasForkEpoch = 0
			}

			headState := state.New(&cfg)
			require.NoError(t, headState.DecodeSSZ(encodedState, int(clparams.ElectraVersion)))
			epoch := headState.Slot() / cfg.SlotsPerEpoch
			require.Equal(t, fork.version, cfg.GetCurrentStateVersion(epoch))

			committee, err := headState.GetBeaconCommitee(headState.Slot(), 0)
			require.NoError(t, err)
			require.Len(t, committee, 13)

			blockRoot, err := headState.BlockRoot()
			require.NoError(t, err)
			source := headState.CurrentJustifiedCheckpoint()
			target := source
			target.Epoch = epoch

			service, syncedData, forkchoiceStore := setupAggregateAndProofTestWithConfig(t, &cfg)
			require.NoError(t, syncedData.OnHeadState(headState))
			forkchoiceStore.FinalizedCheckpointVal = headState.FinalizedCheckpoint()
			forkchoiceStore.Ancestors[headState.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{
				Root: headState.FinalizedCheckpoint().Root,
			}
			forkchoiceStore.Ancestors[epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: target.Root}
			forkchoiceStore.Headers[blockRoot] = &cltypes.BeaconBlockHeader{}

			for _, testCase := range testCases {
				t.Run(testCase.name, func(t *testing.T) {
					committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
					require.NoError(t, committeeBits.SetBitAt(0, true))
					aggregate := &SignedAggregateAndProofForGossip{
						SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{
							Message: &cltypes.AggregateAndProof{
								AggregatorIndex: uint64(committee[0]),
								Aggregate: &solid.Attestation{
									AggregationBits: aggregationBitsWithLength(
										len(committee)+testCase.lengthDelta,
										testCase.trailingSet,
										int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee),
									),
									Data: &solid.AttestationData{
										Slot:            headState.Slot(),
										CommitteeIndex:  0,
										BeaconBlockRoot: blockRoot,
										Source:          source,
										Target:          target,
									},
									CommitteeBits: committeeBits,
								},
							},
						},
					}

					err := service.ProcessMessage(t.Context(), nil, aggregate)
					if !testCase.wantError {
						require.NoError(t, err)
						return
					}
					require.Error(t, err)
					require.NotErrorIs(t, err, ErrIgnore)
					if testCase.wantLengthMismatch {
						require.Contains(t, err.Error(), "aggregation bits length")
					}
				})
			}
		})
	}
}

func TestAggregateAndProofRejectsAggregationBitsLengthMismatchBeforeElectra(t *testing.T) {
	testCases := []struct {
		name        string
		lengthDelta int
		trailingSet bool
	}{
		{name: "n-1 bits", lengthDelta: -1},
		{name: "n+1 bits trailing unset", lengthDelta: 1},
		{name: "n+1 bits trailing set", lengthDelta: 1, trailingSet: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			aggregate, headState := getAggregateAndProofAndState()
			epoch := headState.Slot() / clparams.MainnetBeaconConfig.SlotsPerEpoch
			require.Equal(t, clparams.Phase0Version, clparams.MainnetBeaconConfig.GetCurrentStateVersion(epoch))
			committee, err := headState.GetBeaconCommitee(
				headState.Slot(),
				aggregate.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex,
			)
			require.NoError(t, err)
			require.Len(t, committee, 8)
			aggregate.SignedAggregateAndProof.Message.Aggregate.AggregationBits = aggregationBitsWithLength(
				len(committee)+testCase.lengthDelta,
				testCase.trailingSet,
				2048,
			)

			service, syncedData, forkchoiceStore := setupAggregateAndProofTest(t)
			require.NoError(t, syncedData.OnHeadState(headState))
			forkchoiceStore.FinalizedCheckpointVal = headState.FinalizedCheckpoint()
			forkchoiceStore.Ancestors[headState.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{
				Root: headState.FinalizedCheckpoint().Root,
			}
			forkchoiceStore.Ancestors[aggregate.SignedAggregateAndProof.Message.Aggregate.Data.Slot] = forkchoice.ForkChoiceNode{
				Root: aggregate.SignedAggregateAndProof.Message.Aggregate.Data.Target.Root,
			}
			forkchoiceStore.Headers[aggregate.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}

			err = service.ProcessMessage(t.Context(), nil, aggregate)
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrIgnore)
			require.Contains(t, err.Error(), "aggregation bits length")
		})
	}
}

func TestAggregateAndProofForLateBlockIsProcessedOnceBlockArrives(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })

	cfg := &clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	setValidAggregateSelectionProof(t, cfg, agg, s)
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data

	syncedDataManager := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	forkChoiceMock := mock_services.NewForkChoiceStorageMock(t)
	forkChoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	forkChoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	forkChoiceMock.Ancestors[data.Slot] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	forkChoiceMock.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	forkChoice := &lateBlockForkChoice{ForkChoiceStorageMock: forkChoiceMock, root: data.BeaconBlockRoot}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	verifier := NewBatchSignatureVerifier(ctx, nil)
	verifier.Start()
	opPool := pool.OperationsPool{AttestationsPool: pool.NewOperationPool[common.Bytes96, *solid.Attestation](100, "test")}
	clock := headSlotClock(cfg, syncedDataManager)
	service := NewAggregateAndProofService(ctx, syncedDataManager, forkChoice, clock, cfg, aggregateTestNetworkConfig, opPool, false, verifier, false)

	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, agg), ErrIgnore)

	forkChoice.arrived.Store(true)
	require.Eventually(t, func() bool { return forkChoice.attestingSets.Load() == 1 }, 5*time.Second, 10*time.Millisecond,
		"aggregate was not processed by fork choice after its block arrived")
}

type attestingIndicesRecorder struct {
	*mock_services.ForkChoiceStorageMock
	mu   sync.Mutex
	seen [][]uint64
}

func (f *attestingIndicesRecorder) ProcessAttestingIndicies(_ *solid.Attestation, indices []uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, slices.Clone(indices))
}

func (f *attestingIndicesRecorder) calls() [][]uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

func TestAggregateAndProofIsVerifiedWithoutValidators(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })

	cfg := &clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	setValidAggregateSelectionProof(t, cfg, agg, s)
	aggregate := agg.SignedAggregateAndProof.Message.Aggregate
	data := aggregate.Data
	s.SetVersion(clparams.FuluVersion)

	committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	var expectedIndices []uint64
	for i, validatorIndex := range committee {
		if aggregate.AggregationBits.GetBitAt(i) {
			expectedIndices = append(expectedIndices, uint64(validatorIndex))
		}
	}
	require.NotEmpty(t, expectedIndices)

	syncedDataManager := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, syncedDataManager.OnHeadState(s))
	forkChoiceMock := mock_services.NewForkChoiceStorageMock(t)
	forkChoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
	forkChoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
	forkChoiceMock.Ancestors[data.Slot] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	forkChoiceMock.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	forkChoice := &attestingIndicesRecorder{ForkChoiceStorageMock: forkChoiceMock}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	verifier := NewBatchSignatureVerifier(ctx, nil)
	verifier.Start()
	opPool := pool.OperationsPool{AttestationsPool: pool.NewOperationPool[common.Bytes96, *solid.Attestation](100, "test")}
	clock := headSlotClock(cfg, syncedDataManager)
	service := NewAggregateAndProofService(ctx, syncedDataManager, forkChoice, clock, cfg, aggregateTestNetworkConfig, opPool, false, verifier, false)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, agg))
	require.Eventually(t, func() bool {
		_, ok := opPool.AttestationsPool.Get(aggregate.Signature)
		return ok
	}, 5*time.Second, 10*time.Millisecond, "a verified aggregate must reach the block attestation pool")
	require.Eventually(t, func() bool { return len(forkChoice.calls()) > 0 }, 5*time.Second, 10*time.Millisecond,
		"a verified aggregate must reach fork choice")
	require.Equal(t, [][]uint64{expectedIndices}, forkChoice.calls())
}

func TestAggregateAndProofIgnoresAggregateOutsideGossipSlotWindow(t *testing.T) {
	denebCfg := clparams.MainnetBeaconConfig
	denebCfg.AltairForkEpoch = 0
	denebCfg.BellatrixForkEpoch = 0
	denebCfg.CapellaForkEpoch = 0
	denebCfg.DenebForkEpoch = 0
	for _, tc := range []struct {
		name      string
		cfg       *clparams.BeaconChainConfig
		slotDelta uint64
		nowSlot   uint64
		ignored   bool
	}{
		{name: "current slot", cfg: &clparams.MainnetBeaconConfig, nowSlot: 160},
		{name: "future slot in the head epoch", cfg: &clparams.MainnetBeaconConfig, slotDelta: 5, nowSlot: 160, ignored: true},
		{name: "deneb previous epoch", cfg: &denebCfg, nowSlot: 223},
		{name: "deneb two epochs old while the head lags", cfg: &denebCfg, nowSlot: 225, ignored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg, s := getAggregateAndProofAndState()
			data := agg.SignedAggregateAndProof.Message.Aggregate.Data
			data.Slot += tc.slotDelta
			aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, tc.cfg)
			aggService.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(tc.cfg, tc.nowSlot, 0)
			require.NoError(t, sd.OnHeadState(s))
			fcu.HighestSeenVal = s.Slot()
			fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
			fcu.Ancestors[s.FinalizedCheckpoint().Epoch*tc.cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
			fcu.Ancestors[data.Target.Epoch*tc.cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
			fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
			committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
			require.NoError(t, err)
			agg.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committee[0])

			err = aggService.ProcessMessage(context.Background(), nil, agg)
			if !tc.ignored {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorContains(t, err, "not in propagation range")
		})
	}
}

const invalidSignatureMarker = 0xFF

type coverageFixture struct {
	t         *testing.T
	service   *aggregateAndProofServiceImpl
	fc        *attestingIndicesRecorder
	committee []uint32
	template  *SignedAggregateAndProofForGossip
	blsCalls  atomic.Int32
	gate      func()
	verifier  *BatchSignatureVerifier
}

func newCoverageFixture(t *testing.T) *coverageFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	return newCoverageFixtureFor(t, &cfg, agg, s, cfg.GetCurrentStateVersion(epoch), nil)
}

// newManualCoverageFixture uses a verifier that never starts, so a test decides which queued requests form a batch.
func newManualCoverageFixture(t *testing.T) *coverageFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	verifier := NewBatchSignatureVerifier(ctx, nil)
	f := newCoverageFixtureFor(t, &cfg, agg, s, cfg.GetCurrentStateVersion(epoch), verifier)
	f.verifier = verifier
	return f
}

func newCoverageFixtureFor(t *testing.T, cfg *clparams.BeaconChainConfig, agg *SignedAggregateAndProofForGossip, s *state.CachingBeaconState, version clparams.StateVersion, verifier *BatchSignatureVerifier) *coverageFixture {
	t.Helper()
	saveSignatureGlobals(t)
	f := &coverageFixture{t: t, template: agg}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, _, _ [][]byte) (bool, error) {
		f.blsCalls.Add(1)
		if f.gate != nil {
			f.gate()
		}
		for _, signature := range signatures {
			if signature[0] == invalidSignatureMarker {
				return false, nil
			}
		}
		return true, nil
	})
	service, _ := setupValidAggregateGossipMessageWithVerifier(t, cfg, agg, s, version, verifier)
	f.service = service.(*aggregateAndProofServiceImpl)
	f.fc = &attestingIndicesRecorder{ForkChoiceStorageMock: f.service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)}
	f.service.forkchoiceStore = f.fc
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	var err error
	f.committee, err = s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	return f
}

func bitlistOf(length int, set ...int) *solid.BitList {
	encoded := make([]byte, length/8+1)
	for _, i := range set {
		encoded[i/8] |= 1 << (i % 8)
	}
	encoded[length/8] |= 1 << (length % 8)
	return solid.BitlistFromBytes(encoded, 2048)
}

func (f *coverageFixture) message(aggregator int, bits ...int) *SignedAggregateAndProofForGossip {
	return f.messageWithBits(aggregator, bitlistOf(len(f.committee), bits...))
}

func (f *coverageFixture) messageWithBits(aggregator int, bits *solid.BitList) *SignedAggregateAndProofForGossip {
	template := f.template.SignedAggregateAndProof
	data := *template.Message.Aggregate.Data
	aggregate := &solid.Attestation{AggregationBits: bits, Data: &data}
	if committeeBits := template.Message.Aggregate.CommitteeBits; committeeBits != nil {
		aggregate.CommitteeBits = committeeBits.Copy()
	}
	aggregate.Signature[1] = byte(aggregator)
	signed := &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{
		AggregatorIndex: uint64(f.committee[aggregator]),
		SelectionProof:  template.Message.SelectionProof,
		Aggregate:       aggregate,
	}}
	signed.Signature[1] = byte(aggregator)
	return &SignedAggregateAndProofForGossip{SignedAggregateAndProof: signed}
}

func (f *coverageFixture) process(m *SignedAggregateAndProofForGossip) error {
	return f.service.ProcessMessage(context.Background(), nil, m)
}

// processBatchedNow runs a gossip message to completion, also when the fixture verifier never starts.
func (f *coverageFixture) processBatchedNow(m *SignedAggregateAndProofForGossip) error {
	if f.verifier == nil {
		return f.process(m)
	}
	result := f.submitQueued(m)[0]
	runQueuedBatch(f.t, f.verifier, 1)
	return <-result
}

func awaitResult(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the aggregate result")
		return nil
	}
}

func (f *coverageFixture) processAsync(m *SignedAggregateAndProofForGossip) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f.process(m) }()
	return done
}

// fRuns waits for the callbacks already handed to the started verifier before counting.
func (f *coverageFixture) fRuns() int {
	if f.verifier == nil {
		require.NoError(f.t, f.service.batchSignatureVerifier.FlushAttestations(context.Background()))
	}
	return len(f.fc.calls())
}

func (f *coverageFixture) requireCovered(err error) {
	f.t.Helper()
	require.ErrorIs(f.t, err, ErrIgnore)
	require.ErrorIs(f.t, err, ErrAggregateAlreadyCovered)
}

func (f *coverageFixture) submitQueued(messages ...*SignedAggregateAndProofForGossip) []<-chan error {
	results := make([]<-chan error, 0, len(messages))
	for i, m := range messages {
		results = append(results, f.processAsync(m))
		require.Eventually(f.t, func() bool { return len(f.verifier.aggregateProofVerify) == i+1 }, 5*time.Second, time.Millisecond)
	}
	return results
}

func runQueuedBatch(t *testing.T, verifier *BatchSignatureVerifier, n int) {
	t.Helper()
	items := make([]*AggregateVerificationData, 0, n)
	for range n {
		items = append(items, <-verifier.aggregateProofVerify)
	}
	callbacks, _ := verifier.processSignatureVerification(items)
	for _, callback := range callbacks {
		callback()
	}
}

func TestAggregateAndProofGossipDuplicateIsCoveredWithoutSignatureWork(t *testing.T) {
	f := newCoverageFixture(t)
	require.NoError(t, f.process(f.message(0, 0, 1)))
	calls := f.blsCalls.Load()

	f.requireCovered(f.process(f.message(1, 0, 1)))
	require.Equal(t, calls, f.blsCalls.Load())
	require.Equal(t, 1, f.fRuns())
}

func TestAggregateAndProofGossipCoveredBeforeTargetStateBuild(t *testing.T) {
	f := newCoverageFixture(t)
	data := f.template.SignedAggregateAndProof.Message.Aggregate.Data
	fc := f.fc.ForkChoiceStorageMock
	var builds atomic.Int32
	fc.HeadLacksTargetShuffling = true
	fc.Ancestors[data.Target.Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	fc.TargetBeaconCommitteeFn = func(_ solid.Checkpoint, _, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		builds.Add(1)
		return f.committee, committeeIndex + 1, nil
	}

	require.NoError(t, f.process(f.message(0, 0, 1, 2)))
	require.Equal(t, int32(1), builds.Load())
	calls := f.blsCalls.Load()

	f.requireCovered(f.process(f.message(1, 0, 1)))
	require.Equal(t, calls, f.blsCalls.Load())
	require.Equal(t, int32(1), builds.Load())
	require.Equal(t, 1, f.fRuns())
}

func TestAggregateAndProofGossipCoverage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded [][]int
		incoming []int
		covered  bool
	}{
		{name: "equal bits", recorded: [][]int{{0, 1, 2}}, incoming: []int{0, 1, 2}, covered: true},
		{name: "strict subset", recorded: [][]int{{0, 1, 2}}, incoming: []int{0, 2}, covered: true},
		{name: "strict superset", recorded: [][]int{{0, 1}}, incoming: []int{0, 1, 2}},
		{name: "overlapping", recorded: [][]int{{0, 1}}, incoming: []int{1, 2}},
		{name: "disjoint", recorded: [][]int{{0, 1}}, incoming: []int{2, 3}},
		{name: "covered only by the union of two entries", recorded: [][]int{{0, 1}, {2, 3}}, incoming: []int{1, 2}},
		{name: "subset of the second entry", recorded: [][]int{{0, 1}, {2, 3, 4}}, incoming: []int{3, 4}, covered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCoverageFixture(t)
			for i, bits := range tc.recorded {
				require.NoError(t, f.process(f.message(i, bits...)))
			}
			calls := f.blsCalls.Load()
			err := f.process(f.message(len(tc.recorded), tc.incoming...))
			if tc.covered {
				f.requireCovered(err)
				require.Equal(t, calls, f.blsCalls.Load())
				require.Equal(t, len(tc.recorded), f.fRuns())
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestAggregateAndProofGossipDifferentDataRootHasItsOwnCoverage(t *testing.T) {
	f := newCoverageFixture(t)
	otherRoot := func(aggregator int, bits ...int) *SignedAggregateAndProofForGossip {
		m := f.message(aggregator, bits...)
		m.SignedAggregateAndProof.Message.Aggregate.Data.Source.Root[0] ^= 1
		return m
	}
	require.NoError(t, f.process(f.message(0, 0, 1, 2)))
	require.NoError(t, f.process(otherRoot(1, 0, 1)))
	f.requireCovered(f.process(otherRoot(2, 0, 1)))
	require.NoError(t, f.process(otherRoot(3, 2)))
}

func TestAggregateAndProofGossipDifferentBitlistLengthIsNotCovered(t *testing.T) {
	f := newCoverageFixture(t)
	last := len(f.committee) - 1
	require.NoError(t, f.process(f.message(0, 0, 1, last)))
	calls := f.blsCalls.Load()

	err := f.process(f.messageWithBits(1, bitlistOf(last, 0, 1)))
	require.ErrorContains(t, err, "aggregation bits length")
	require.NotErrorIs(t, err, ErrAggregateAlreadyCovered)
	require.Equal(t, calls, f.blsCalls.Load())
}

func TestAggregateAndProofElectraCommitteeIndexIsPartOfCoverageKey(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	cfg.TargetCommitteeSize = 2

	_, _, fixtureState := tests.GetElectraRandom()
	encodedState, err := fixtureState.EncodeSSZ(nil)
	require.NoError(t, err)
	headState := state.New(&cfg)
	require.NoError(t, headState.DecodeSSZ(encodedState, int(clparams.ElectraVersion)))
	epoch := headState.Slot() / cfg.SlotsPerEpoch
	require.GreaterOrEqual(t, headState.CommitteeCount(epoch), uint64(2))

	blockRoot, err := headState.BlockRoot()
	require.NoError(t, err)
	source := headState.CurrentJustifiedCheckpoint()
	target := source
	target.Epoch = epoch
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	template := &SignedAggregateAndProofForGossip{SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: &cltypes.AggregateAndProof{
		Aggregate: &solid.Attestation{
			AggregationBits: bitlistOf(1),
			Data:            &solid.AttestationData{Slot: headState.Slot(), BeaconBlockRoot: blockRoot, Source: source, Target: target},
			CommitteeBits:   committeeBits,
		},
	}}}
	f := newCoverageFixtureFor(t, &cfg, template, headState, clparams.ElectraVersion, nil)
	f.fc.Ancestors[epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: target.Root}

	committees := make([][]uint32, 2)
	for i := range committees {
		committees[i], err = headState.GetBeaconCommitee(headState.Slot(), uint64(i))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(committees[i]), 2)
	}
	message := func(committee int, aggregator int, bits ...int) *SignedAggregateAndProofForGossip {
		f.committee = committees[committee]
		m := f.message(aggregator, bits...)
		bitVector := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
		require.NoError(t, bitVector.SetBitAt(committee, true))
		m.SignedAggregateAndProof.Message.Aggregate.CommitteeBits = bitVector
		return m
	}

	require.NoError(t, f.process(message(0, 0, 0, 1)))
	require.NoError(t, f.process(message(1, 0, 0, 1)))
	f.requireCovered(f.process(message(0, 1, 0, 1)))
	f.requireCovered(f.process(message(1, 1, 0, 1)))
}

func TestAggregateAndProofGloasDataIndexIsNotCoveredByOtherIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)
	f := newCoverageFixtureFor(t, &cfg, agg, s, clparams.GloasVersion, nil)
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	blockRoot := data.BeaconBlockRoot
	fc := f.fc.ForkChoiceStorageMock
	fc.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot - 1}
	fc.VerifiedPayloads = map[common.Hash]bool{blockRoot: true}

	require.NoError(t, f.process(f.message(0, 0, 1)))
	indexOne := f.message(1, 0, 1)
	indexOne.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1
	require.NoError(t, f.process(indexOne))
	f.requireCovered(f.process(f.message(2, 0, 1)))
}

func TestAggregateAndProofInvalidMessagesRecordNothing(t *testing.T) {
	f := newCoverageFixture(t)

	badSignature := f.message(0, 0, 1)
	badSignature.SignedAggregateAndProof.Signature[0] = invalidSignatureMarker
	require.ErrorIs(t, f.process(badSignature), ErrInvalidBlsSignature)

	outsideCommittee := f.message(1, 0, 1)
	outsideCommittee.SignedAggregateAndProof.Message.AggregatorIndex = 1 << 30
	require.Error(t, f.process(outsideCommittee))

	noAttesters := f.message(2)
	require.Error(t, f.process(noAttesters))

	seen := f.service.seenAggreatorIndexes
	target := f.template.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch
	require.Zero(t, coverageEntries(seen, target))
	for _, aggregator := range []uint64{uint64(f.committee[0]), uint64(f.committee[2]), 1 << 30} {
		_, ok := seen.peek(seenAggregateIndex{epoch: target, index: aggregator})
		require.False(t, ok, "aggregator %d", aggregator)
	}

	require.NoError(t, f.process(f.message(0, 0, 1)))
	require.Equal(t, 1, f.fRuns())
}

func TestAggregateAndProofSameBatchClaimsEqualAggregatesOnce(t *testing.T) {
	for _, withInvalid := range []bool{false, true} {
		t.Run(fmt.Sprintf("with invalid aggregate %v", withInvalid), func(t *testing.T) {
			f := newManualCoverageFixture(t)
			messages := []*SignedAggregateAndProofForGossip{f.message(0, 0, 1, 2), f.message(1, 0, 1, 2)}
			if withInvalid {
				invalid := f.message(2, 3, 4)
				invalid.SignedAggregateAndProof.Signature[0] = invalidSignatureMarker
				messages = append(messages, invalid)
			}
			results := f.submitQueued(messages...)
			runQueuedBatch(t, f.verifier, len(messages))

			var errs []error
			for _, result := range results {
				errs = append(errs, <-result)
			}
			require.NoError(t, errs[0])
			f.requireCovered(errs[1])
			if withInvalid {
				require.ErrorIs(t, errs[2], ErrInvalidBlsSignature)
			}
			require.Equal(t, 1, f.fRuns())
		})
	}
}

func TestAggregateAndProofImmediateSubmissionAlreadyCoveredStillRuns(t *testing.T) {
	f := newCoverageFixture(t)
	require.NoError(t, f.process(f.message(0, 0, 1, 2)))

	immediate := f.message(1, 0, 1)
	immediate.ImmediateProcess = true
	require.NoError(t, f.process(immediate))
	require.Equal(t, 2, f.fRuns())
}

func TestAggregateAndProofImmediateSubmissionCoversLaterGossip(t *testing.T) {
	f := newCoverageFixture(t)
	immediate := f.message(0, 0, 1, 2)
	immediate.ImmediateProcess = true
	require.NoError(t, f.process(immediate))
	calls := f.blsCalls.Load()

	f.requireCovered(f.process(f.message(1, 0, 1)))
	require.Equal(t, calls, f.blsCalls.Load())
}

func TestAggregateAndProofCoveredAggregateDoesNotConsumeAggregator(t *testing.T) {
	f := newCoverageFixture(t)
	require.NoError(t, f.process(f.message(0, 0, 1, 2)))
	f.requireCovered(f.process(f.message(1, 0, 1)))
	require.NoError(t, f.process(f.message(1, 0, 1, 2, 3)))
}

func TestAggregateAndProofCancelledBatchedRequestRecordsNothing(t *testing.T) {
	f := newCoverageFixture(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	var first atomic.Bool
	f.gate = func() {
		if first.CompareAndSwap(false, true) {
			close(entered)
		}
		<-release
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.service.ProcessMessage(ctx, nil, f.message(0, 0, 1)) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("returned before signature verification: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for signature verification")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrIgnore)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled request did not return while verification was blocked")
	}
	unblock()
	require.NoError(t, f.service.batchSignatureVerifier.FlushAttestations(context.Background()))

	require.Zero(t, f.fRuns())
	f.gate = nil
	require.NoError(t, f.process(f.message(1, 0, 1)))
	require.NoError(t, f.process(f.message(0, 0, 1, 2)))
}

func TestAggregateAndProofSameAggregatorTwoIncomparableAggregates(t *testing.T) {
	requireOneWinner := func(t *testing.T, f *coverageFixture, bits [][]int, errs ...error) {
		t.Helper()
		var winners int
		var loserBits []int
		for i, err := range errs {
			if err == nil {
				winners++
				continue
			}
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
			loserBits = bits[i]
		}
		require.Equal(t, 1, winners)
		require.Equal(t, 1, f.fRuns())
		require.NoError(t, f.processBatchedNow(f.message(3, loserBits...)))
	}
	bitsA, bitsB := []int{0, 1}, []int{2, 3}

	t.Run("one batch", func(t *testing.T) {
		f := newManualCoverageFixture(t)
		results := f.submitQueued(f.message(0, 0, 1), f.message(0, 2, 3))
		runQueuedBatch(t, f.verifier, 2)
		requireOneWinner(t, f, [][]int{bitsA, bitsB}, awaitResult(t, results[0]), awaitResult(t, results[1]))
	})

	t.Run("individual fallback", func(t *testing.T) {
		f := newManualCoverageFixture(t)
		invalid := f.message(1, 4, 5)
		invalid.SignedAggregateAndProof.Signature[0] = invalidSignatureMarker
		results := f.submitQueued(f.message(0, 0, 1), f.message(0, 2, 3), invalid)
		runQueuedBatch(t, f.verifier, 3)
		requireOneWinner(t, f, [][]int{bitsA, bitsB}, awaitResult(t, results[0]), awaitResult(t, results[1]))
		require.ErrorIs(t, awaitResult(t, results[2]), ErrInvalidBlsSignature)
	})

	t.Run("concurrent immediate submissions", func(t *testing.T) {
		f := newCoverageFixture(t)
		var entered atomic.Int32
		f.gate = func() {
			entered.Add(1)
			assert.Eventually(t, func() bool { return entered.Load() >= 2 }, 5*time.Second, time.Millisecond)
		}
		first, second := f.message(0, 0, 1), f.message(0, 2, 3)
		first.ImmediateProcess, second.ImmediateProcess = true, true
		firstDone, secondDone := f.processAsync(first), f.processAsync(second)
		requireOneWinner(t, f, [][]int{bitsA, bitsB}, awaitResult(t, firstDone), awaitResult(t, secondDone))
	})

	t.Run("immediate submission wins before the gossip message is queued", func(t *testing.T) {
		f := newCoverageFixture(t)
		immediate := f.message(0, 2, 3)
		immediate.ImmediateProcess = true
		require.NoError(t, f.process(immediate))
		requireOneWinner(t, f, [][]int{bitsB, bitsA}, nil, f.process(f.message(0, bitsA...)))
	})

	t.Run("immediate submission wins while the gossip message is queued", func(t *testing.T) {
		f := newManualCoverageFixture(t)
		immediate := f.message(0, 2, 3)
		immediate.ImmediateProcess = true
		results := f.submitQueued(f.message(0, 0, 1))
		immediateErr := f.process(immediate)
		runQueuedBatch(t, f.verifier, 1)
		requireOneWinner(t, f, [][]int{bitsB, bitsA}, immediateErr, awaitResult(t, results[0]))
	})

	t.Run("gossip message wins while the immediate submission is verifying", func(t *testing.T) {
		f := newManualCoverageFixture(t)
		immediate := f.message(0, 2, 3)
		immediate.ImmediateProcess = true
		var first atomic.Bool
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		entered := make(chan struct{})
		f.gate = func() {
			if first.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		}
		immediateDone := f.processAsync(immediate)
		select {
		case <-entered:
		case err := <-immediateDone:
			t.Fatalf("returned before signature verification: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for signature verification")
		}
		results := f.submitQueued(f.message(0, 0, 1))
		runQueuedBatch(t, f.verifier, 1)
		unblock()
		requireOneWinner(t, f, [][]int{bitsB, bitsA}, awaitResult(t, immediateDone), awaitResult(t, results[0]))
	})
}

func TestAggregateAndProofImmediateRetryClassification(t *testing.T) {
	f := newCoverageFixture(t)
	gossip := f.message(0, 0, 1)
	require.NoError(t, f.process(gossip))
	retry := *gossip
	retry.ImmediateProcess = true
	err := f.process(&retry)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)

	immediate := f.message(1, 0, 1, 2)
	immediate.ImmediateProcess = true
	require.NoError(t, f.process(immediate))
	require.ErrorIs(t, f.process(immediate), ErrAggregatorAlreadySeen)

	covered := f.message(2, 0, 1)
	covered.ImmediateProcess = true
	require.NoError(t, f.process(covered))
	err = f.process(covered)
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
	require.NotErrorIs(t, err, ErrAggregateAlreadyCovered)
}
