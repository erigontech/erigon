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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	blst "github.com/supranational/blst/bindings/go"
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
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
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
	fcu.Ancestors[s.FinalizedCheckpoint().Epoch*clparams.MainnetBeaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: common.Hash{0xff}}
	fcu.HeadLacksTargetShuffling = true
	fcu.Headers[agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch = 999999
	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorContains(t, err, "invalid target epoch in aggregate and proof", "the target epoch is checked before the committee is computed")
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
	data, bits := distinctAggregateBits()
	addErr := aggService.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: message.Aggregate.Data.Target.Epoch,
		index: message.AggregatorIndex,
	}, common.Hash{0x81}, data, bits, false)
	require.NoError(t, addErr)

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
}

func TestAggregateAndProofSeenAggregatorIsIgnoredBeforeTargetEpochCheck(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	aggService, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	message := agg.SignedAggregateAndProof.Message
	fcu.Headers[message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	data, bits := distinctAggregateBits()
	message.Aggregate.Data.Target.Epoch--
	addErr := aggService.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: message.Aggregate.Data.Target.Epoch,
		index: message.AggregatorIndex,
	}, common.Hash{0x81}, data, bits, false)
	require.NoError(t, addErr)

	err := aggService.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore, "a seen aggregator is ignored before the target epoch is checked")
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
}

func TestAggregateAndProofOutsideSlotWindowIsIgnoredBeforeTargetEpochCheck(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, sd.OnHeadState(s))
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	data.Slot += clparams.MainnetBeaconConfig.SlotsPerEpoch

	err := service.ProcessMessage(t.Context(), nil, agg)
	require.ErrorIs(t, err, errAggregateNotInPropagationRange)
	require.ErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofSeenAggregatorUnknownBlockIsIgnoredWithoutQueue(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, _ := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, sd.OnHeadState(s))
	impl := service.(*aggregateAndProofServiceImpl)
	message := agg.SignedAggregateAndProof.Message
	data, bits := distinctAggregateBits()
	addErr := impl.seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: message.Aggregate.Data.Target.Epoch,
		index: message.AggregatorIndex,
	}, common.Hash{0x81}, data, bits, false)
	require.NoError(t, addErr)

	err := service.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.Empty(t, impl.awaitingBlock.byRoot)
	require.Zero(t, impl.awaitingBlock.replays)
}

func TestAggregateAndProofUnseenAggregatorWithExpiredTargetIsRejected(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, sd.OnHeadState(s))
	message := agg.SignedAggregateAndProof.Message
	fcu.Headers[message.Aggregate.Data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
	epoch := message.Aggregate.Data.Target.Epoch
	data, bits := distinctAggregateBits()
	addErr := service.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{epoch: epoch, index: message.AggregatorIndex + 1}, common.Hash{0x81}, data, bits, false)
	require.NoError(t, addErr)
	message.Aggregate.Data.Target.Epoch = epoch - 5

	err := service.ProcessMessage(context.Background(), nil, agg)
	require.EqualError(t, err, "invalid target epoch in aggregate and proof")
}

func TestAggregateAndProofUnknownBlockIsIgnoredBeforeTargetEpochCheck(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion, clparams.GloasVersion} {
		fixture, s := getAggregateAndProofAndStateForVersion(t, version)
		for _, tc := range []struct {
			name          string
			immediate     bool
			previousEpoch bool
			targetDelta   int64
			queued        int
		}{
			{name: "gossip, matching target epoch", queued: 1},
			{name: "gossip, matching target epoch in the previous epoch", previousEpoch: true, queued: 1},
			{name: "gossip, target epoch too new", targetDelta: 1},
			{name: "gossip, target epoch too old", targetDelta: -1},
			{name: "api, matching target epoch", immediate: true},
			{name: "api, target epoch too new", immediate: true, targetDelta: 1},
		} {
			t.Run(version.String()+" "+tc.name, func(t *testing.T) {
				cfg := forkBoundaryConfig(version)
				signed := *fixture.SignedAggregateAndProof
				message := *signed.Message
				message.Aggregate = message.Aggregate.Copy()
				signed.Message = &message
				agg := &SignedAggregateAndProofForGossip{
					SignedAggregateAndProof: &signed,
					ImmediateProcess:        tc.immediate,
				}
				service, sd, fcu := setupAggregateAndProofGossipTestWithConfig(t, &cfg)
				require.NoError(t, sd.OnHeadState(s))
				data := agg.SignedAggregateAndProof.Message.Aggregate.Data
				if tc.previousEpoch {
					data.Slot = data.Target.Epoch*cfg.SlotsPerEpoch - 1
					data.Target.Epoch--
				}
				data.Target.Epoch = uint64(int64(data.Target.Epoch) + tc.targetDelta)
				impl := service.(*aggregateAndProofServiceImpl)
				digest, err := impl.ethClock.ComputeForkDigest(data.Slot / cfg.SlotsPerEpoch)
				require.NoError(t, err)
				agg.SetTopicForkDigest(digest)

				err = service.ProcessMessage(t.Context(), nil, agg)
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorIs(t, err, ErrBlockNotSeen)
				require.Equal(t, tc.queued, impl.awaitingBlock.replays)

				if tc.targetDelta != 0 {
					fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
					err = service.ProcessMessage(t.Context(), nil, agg)
					require.EqualError(t, err, "invalid target epoch in aggregate and proof")
				}
			})
		}
	}
}

func TestAggregateAndProofWrongTargetEpochForInvalidBlockIsRejected(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, sd.OnHeadState(s))
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	fcu.InvalidBlocks = map[common.Hash]struct{}{data.BeaconBlockRoot: {}}
	fcu.PayloadStatusByRootMap[data.BeaconBlockRoot] = execution_client.PayloadStatusInvalidated

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, agg), ErrBlockNotSeen)

	data.Target.Epoch++
	require.EqualError(t, service.ProcessMessage(t.Context(), nil, agg), "invalid target epoch in aggregate and proof")
}

func coveringAggregatePair(t *testing.T, firstBits, secondBits []byte) (AggregateAndProofService, *SignedAggregateAndProofForGossip, *SignedAggregateAndProofForGossip) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	first, s := getAggregateAndProofAndState()
	if firstBits != nil {
		first.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes(firstBits, 2048)
	}
	data := first.SignedAggregateAndProof.Message.Aggregate.Data
	version := cfg.GetCurrentStateVersion(data.Slot / cfg.SlotsPerEpoch)
	service, encoded := setupValidAggregateGossipMessage(t, &cfg, first, s, version)
	committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	require.NoError(t, err)
	other := slices.IndexFunc(committee, func(index uint32) bool {
		return uint64(index) != first.SignedAggregateAndProof.Message.AggregatorIndex
	})
	require.GreaterOrEqual(t, other, 0)
	second, err := service.DecodeGossipMessage("peer", encoded, version)
	require.NoError(t, err)
	second.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committee[other])
	if secondBits != nil {
		second.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes(secondBits, 2048)
	}
	second.SignedAggregateAndProof.Signature[0] ^= 1
	return service, first, second
}

func TestAggregateAndProofAggregateCoveredByAnotherAggregatorIsIgnored(t *testing.T) {
	saveSignatureGlobals(t)
	var verifications atomic.Int32
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return verifications.Add(1) == 1, nil })
	service, first, second := coveringAggregatePair(t, nil, nil)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, first))
	err := service.ProcessMessage(context.Background(), nil, second)
	require.ErrorIs(t, err, ErrIgnore, "an aggregate whose bits a seen aggregate already covers must be ignored")
	require.ErrorIs(t, err, ErrAggregateAlreadyCovered)
}

func TestAggregateAndProofCoveredAggregateInOneBatchIsIgnored(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	service, first, second := coveringAggregatePair(t, nil, nil)
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	service.(*aggregateAndProofServiceImpl).batchSignatureVerifier = verifier

	errs := processInOneBatch(t, verifier, verifier.aggregateProofVerify,
		func() error { return service.ProcessMessage(context.Background(), nil, first) },
		func() error { return service.ProcessMessage(context.Background(), nil, second) },
	)
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], ErrIgnore)
	require.ErrorIs(t, errs[1], ErrAggregateAlreadyCovered)
}

func TestAggregateAndProofCoverageIsDirectional(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second []byte
		want          error
	}{
		{"strict subset is ignored", []byte{0x03, 0x01}, []byte{0x01, 0x01}, ErrAggregateAlreadyCovered},
		{"larger aggregate is accepted", []byte{0x01, 0x01}, []byte{0x03, 0x01}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveSignatureGlobals(t)
			blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
			service, first, second := coveringAggregatePair(t, tc.first, tc.second)

			require.NoError(t, service.ProcessMessage(context.Background(), nil, first))
			err := service.ProcessMessage(context.Background(), nil, second)
			if tc.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestAggregateAndProofEmptyAggregateIsIgnoredAfterCoverage(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	service, first, second := coveringAggregatePair(t, []byte{0x03, 0x01}, []byte{0x00, 0x01})

	require.NoError(t, service.ProcessMessage(context.Background(), nil, first))
	err := service.ProcessMessage(context.Background(), nil, second)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregateAlreadyCovered)

	service, _, second = coveringAggregatePair(t, []byte{0x03, 0x01}, []byte{0x00, 0x01})
	err = service.ProcessMessage(context.Background(), nil, second)
	require.NotErrorIs(t, err, ErrIgnore)
	require.EqualError(t, err, "no attesting indicies")
}

func TestAggregateAndProofElectraCoverageUsesCommitteeBits(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	cfg.TargetCommitteeSize = 1
	first, fixtureState := getAggregateAndProofAndStateForVersion(t, clparams.ElectraVersion)
	encodedState, err := fixtureState.EncodeSSZ(nil)
	require.NoError(t, err)
	s := state.New(&cfg)
	require.NoError(t, s.DecodeSSZ(encodedState, int(clparams.BellatrixVersion)))
	data := first.SignedAggregateAndProof.Message.Aggregate.Data
	first.SignedAggregateAndProof.Message.Aggregate.AggregationBits = solid.BitlistFromBytes([]byte{0b11}, 2048)
	committeeA, err := s.GetBeaconCommitee(data.Slot, 0)
	require.NoError(t, err)
	committeeB, err := s.GetBeaconCommitee(data.Slot, 1)
	require.NoError(t, err)
	require.NotEmpty(t, committeeA)
	require.NotEmpty(t, committeeB)
	first.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committeeA[0])
	service, encoded := setupValidAggregateGossipMessage(t, &cfg, first, s, clparams.ElectraVersion)
	second, err := service.DecodeGossipMessage("peer", encoded, clparams.ElectraVersion)
	require.NoError(t, err)
	firstDataRoot, err := data.HashSSZ()
	require.NoError(t, err)
	secondDataRoot, err := second.SignedAggregateAndProof.Message.Aggregate.Data.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, firstDataRoot, secondDataRoot)
	second.SignedAggregateAndProof.Message.AggregatorIndex = uint64(committeeB[0])
	require.NotEqual(t,
		first.SignedAggregateAndProof.Message.AggregatorIndex,
		second.SignedAggregateAndProof.Message.AggregatorIndex,
	)
	committeeBits := solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(1, true))
	second.SignedAggregateAndProof.Message.Aggregate.CommitteeBits = committeeBits
	foundSelectionProof := false
	for i := range 256 {
		second.SignedAggregateAndProof.Message.SelectionProof[0] = byte(i)
		if state.IsAggregator(&cfg, uint64(len(committeeB)), second.SignedAggregateAndProof.Message.SelectionProof) {
			foundSelectionProof = true
			break
		}
	}
	require.True(t, foundSelectionProof)
	require.Equal(t,
		first.SignedAggregateAndProof.Message.Aggregate.AggregationBits.Bytes(),
		second.SignedAggregateAndProof.Message.Aggregate.AggregationBits.Bytes(),
	)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, first))
	require.NoError(t, service.ProcessMessage(context.Background(), nil, second))
}

var aggregateBitsSeq atomic.Uint64

func distinctAggregateBits() (seenAggregateData, []byte) {
	var root common.Hash
	binary.BigEndian.PutUint64(root[:], aggregateBitsSeq.Add(1))
	return seenAggregateData{root: root}, []byte{0x03}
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
	aggregateRoot, err := aggregate.SignedAggregateAndProof.HashSSZ()
	require.NoError(t, err)
	seenData, bits := distinctAggregateBits()
	addErr := service.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: data.Target.Epoch,
		index: aggregatorIndex,
	}, aggregateRoot, seenData, bits, false)
	require.NoError(t, addErr)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.Zero(t, targetCalls)
}

func TestAggregateAndProofImmediateRetryBeforeTargetShuffling(t *testing.T) {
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
	seenData, bits := distinctAggregateBits()
	addErr := service.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: data.Target.Epoch,
		index: aggregatorIndex,
	}, aggregateRoot, seenData, bits, true)
	require.NoError(t, addErr)

	err = service.ProcessMessage(context.Background(), nil, aggregate)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
	require.Zero(t, targetCalls)
}

func TestAggregateAndProofImmediateRetryChecksGloasPayload(t *testing.T) {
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
	cfg.GloasForkEpoch = 0
	agg, s := getAggregateAndProofAndStateForVersion(t, clparams.GloasVersion)
	agg.SignedAggregateAndProof.Message.Aggregate.Data.CommitteeIndex = 1
	blockRoot := agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot
	service, _ := setupValidAggregateGossipMessage(t, &cfg, agg, s, clparams.GloasVersion)
	fcu := service.(*aggregateAndProofServiceImpl).forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
	fcu.VerifiedPayloads = map[common.Hash]bool{blockRoot: true}
	agg.ImmediateProcess = true

	require.NoError(t, service.ProcessMessage(context.Background(), nil, agg))
	fcu.VerifiedPayloads[blockRoot] = false
	fcu.PayloadStatusByRootMap[blockRoot] = execution_client.PayloadStatusInvalidated

	err := service.ProcessMessage(context.Background(), nil, agg)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)
	require.Contains(t, err.Error(), "execution payload is invalid")

	gossip := *agg
	gossip.ImmediateProcess = false
	err = service.ProcessMessage(context.Background(), nil, &gossip)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)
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

func TestAggregateAndProofForFailedBlockIsRejected(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	fcu.InvalidBlocks = map[common.Hash]struct{}{agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot: {}}

	err := service.ProcessMessage(t.Context(), nil, agg)
	require.ErrorContains(t, err, "failed validation")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestAggregateAndProofForBlockWithInvalidPayloadIsIgnored(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofTest(t)
	require.NoError(t, sd.OnHeadState(s))
	blockRoot := agg.SignedAggregateAndProof.Message.Aggregate.Data.BeaconBlockRoot
	fcu.InvalidBlocks = map[common.Hash]struct{}{blockRoot: {}}
	fcu.PayloadStatusByRootMap[blockRoot] = execution_client.PayloadStatusInvalidated

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, agg), ErrIgnore)
	require.Zero(t, service.(*aggregateAndProofServiceImpl).awaitingBlock.replays)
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
	service.(*aggregateAndProofServiceImpl).ethClock = clockAtSlot(&cfg, s.Slot()+2*cfg.SlotsPerEpoch, 0)
	err = service.ProcessMessage(context.Background(), nil, agg)
	require.ErrorIs(t, err, ErrIgnore)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen, "an exact retry after the window must not be allowed to publish again")
}

func setupLateSeenAggregate(t *testing.T, version clparams.StateVersion) (*SignedAggregateAndProofForGossip, *state.CachingBeaconState, *aggregateAndProofServiceImpl, *lateBlockForkChoice) {
	t.Helper()
	cfg := forkBoundaryConfig(version)
	agg, s := getAggregateAndProofAndStateForVersion(t, version)
	service, syncedData, fc := setupAggregateAndProofTestWithConfig(t, &cfg)
	require.NoError(t, syncedData.OnHeadState(s))
	prepareTargetShufflingAggregate(t, s, fc, agg, nil, true)
	fc.HeadLacksTargetShuffling = false
	forkChoice := &lateBlockForkChoice{ForkChoiceStorageMock: fc}
	impl := service.(*aggregateAndProofServiceImpl)
	impl.forkchoiceStore = forkChoice
	return agg, s, impl, forkChoice
}

// recordSeenAggregate records the aggregator of an Electra or later aggregate as seen with other bits. With
// otherAggregator it records the bits of the aggregate instead, for another aggregator.
func recordSeenAggregate(t *testing.T, service *aggregateAndProofServiceImpl, message *cltypes.AggregateAndProof, otherAggregator bool) {
	t.Helper()
	aggregate := message.Aggregate
	aggregatorIndex := message.AggregatorIndex
	seenData, bits := distinctAggregateBits()
	if otherAggregator {
		dataRoot, err := aggregate.Data.HashSSZ()
		require.NoError(t, err)
		aggregatorIndex++
		seenData = seenAggregateData{root: dataRoot, committee: uint64(aggregate.CommitteeBits.GetOnIndices()[0])}
		bits = aggregate.AggregationBits.Bytes()
	}
	require.NoError(t, service.seenAggreatorIndexes.add(seenAggregateIndex{epoch: aggregate.Data.Target.Epoch, index: aggregatorIndex},
		common.Hash{0x81}, seenData, bits, false))
}

func TestAggregateAndProofSeenDuringCommitteeLookupIsIgnoredBeforeRejects(t *testing.T) {
	for _, tt := range []struct {
		name       string
		version    clparams.StateVersion
		setup      func(t *testing.T, aggregate *solid.Attestation, s *state.CachingBeaconState, forkChoice *lateBlockForkChoice)
		wantReject string
		// otherAggregator records the bits for another aggregator instead of the aggregate's own one.
		otherAggregator bool
	}{
		{
			name:    "invalid signature before the target state build",
			version: clparams.ElectraVersion,
			setup: func(_ *testing.T, _ *solid.Attestation, _ *state.CachingBeaconState, forkChoice *lateBlockForkChoice) {
				forkChoice.HeadLacksTargetShuffling = true
				blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return false, nil })
			},
			wantReject: ErrInvalidBlsSignature.Error(),
		},
		{
			name:    "committee index out of range",
			version: clparams.ElectraVersion,
			setup: func(t *testing.T, aggregate *solid.Attestation, s *state.CachingBeaconState, _ *lateBlockForkChoice) {
				aggregate.CommitteeBits = solid.NewBitVector(int(clparams.MainnetBeaconConfig.MaxCommitteesPerSlot))
				require.NoError(t, aggregate.CommitteeBits.SetBitAt(int(s.CommitteeCount(aggregate.Data.Target.Epoch)), true))
			},
			wantReject: errCommitteeIndexOutOfRange.Error(),
		},
		{
			name:    "payload index for a block from the same slot",
			version: clparams.GloasVersion,
			setup: func(_ *testing.T, aggregate *solid.Attestation, _ *state.CachingBeaconState, _ *lateBlockForkChoice) {
				aggregate.Data.CommitteeIndex = 1
			},
			wantReject: "must be 0 when block.slot == aggregate.data.slot",
		},
		{
			name:    "one aggregation bit more than the committee size",
			version: clparams.ElectraVersion,
			setup: func(_ *testing.T, aggregate *solid.Attestation, _ *state.CachingBeaconState, _ *lateBlockForkChoice) {
				aggregate.AggregationBits = solid.BitlistFromBytes([]byte{1, 2}, 2048)
			},
			wantReject: "does not match committee size",
		},
		{
			name:    "bits covered by another aggregator and one aggregation bit more than the committee size",
			version: clparams.ElectraVersion,
			setup: func(_ *testing.T, aggregate *solid.Attestation, _ *state.CachingBeaconState, _ *lateBlockForkChoice) {
				aggregate.AggregationBits = solid.BitlistFromBytes([]byte{1, 2}, 2048)
			},
			wantReject:      "does not match committee size",
			otherAggregator: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			agg, s, service, forkChoice := setupLateSeenAggregate(t, tt.version)
			message := agg.SignedAggregateAndProof.Message
			tt.setup(t, message.Aggregate, s, forkChoice)

			err := service.ProcessMessage(t.Context(), nil, agg)
			require.ErrorContains(t, err, tt.wantReject)
			require.NotErrorIs(t, err, ErrIgnore)

			wantErr := ErrAggregatorAlreadyKnown
			if tt.otherAggregator {
				wantErr = ErrAggregateAlreadyCovered
			}
			forkChoice.onCommitteeLookup = func() { recordSeenAggregate(t, service, message, tt.otherAggregator) }
			err = service.ProcessMessage(t.Context(), nil, agg)
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorIs(t, err, wantErr)
		})
	}
}

// The API publishes an aggregate again on ErrAggregatorAlreadySeen, so the payload must still be checked first.
func TestAggregateAndProofImmediateRetryDuringCommitteeLookupChecksGloasPayload(t *testing.T) {
	for _, tt := range []struct {
		name     string
		verified bool
	}{
		{name: "verified payload", verified: true},
		{name: "invalidated payload"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			agg, _, service, forkChoice := setupLateSeenAggregate(t, clparams.GloasVersion)
			message := agg.SignedAggregateAndProof.Message
			data := message.Aggregate.Data
			data.CommitteeIndex = 1
			agg.ImmediateProcess = true
			forkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot - 1}
			forkChoice.VerifiedPayloads = map[common.Hash]bool{data.BeaconBlockRoot: tt.verified}
			if !tt.verified {
				forkChoice.PayloadStatusByRootMap[data.BeaconBlockRoot] = execution_client.PayloadStatusInvalidated
			}
			forkChoice.onCommitteeLookup = func() {
				root, err := agg.SignedAggregateAndProof.HashSSZ()
				require.NoError(t, err)
				seenData, bits := distinctAggregateBits()
				require.NoError(t, service.seenAggreatorIndexes.add(seenAggregateIndex{
					epoch: data.Target.Epoch,
					index: message.AggregatorIndex,
				}, root, seenData, bits, true))
			}

			err := service.ProcessMessage(t.Context(), nil, agg)
			if tt.verified {
				require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
				return
			}
			require.ErrorContains(t, err, "execution payload is invalid")
			require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)
		})
	}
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
		data, bits := distinctAggregateBits()
		addErr := seen.add(seenAggregateIndex{epoch: epoch, index: 1_000_000 + index}, common.Hash{}, data, bits, false)
		require.NoError(t, addErr)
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
	data, bits := distinctAggregateBits()
	addErr := seen.add(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{1}, data, bits, false)
	require.NoError(t, addErr)
	data, bits = distinctAggregateBits()
	addErr = seen.add(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{2}, data, bits, false)
	require.ErrorIs(t, addErr, ErrAggregatorAlreadyKnown)
	data, bits = distinctAggregateBits()
	addErr = seen.add(seenAggregateIndex{epoch: 14, index: 1}, common.Hash{3}, data, bits, false)
	require.NoError(t, addErr)

	data, bits = distinctAggregateBits()
	err := seen.lookup(seenAggregateIndex{epoch: 9, index: 8}, data, bits, false, common.Hash{})
	require.NoError(t, err)

	data, bits = distinctAggregateBits()
	err = seen.lookup(seenAggregateIndex{epoch: 9, index: 7}, data, bits, true, common.Hash{1})
	require.ErrorIs(t, err, ErrAggregatorAlreadySeen)
	err = seen.lookup(seenAggregateIndex{epoch: 9, index: 7}, data, bits, true, common.Hash{2})
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	require.NotErrorIs(t, err, ErrAggregatorAlreadySeen)

	data, bits = distinctAggregateBits()
	addErr = seen.add(seenAggregateIndex{epoch: 15, index: 1}, common.Hash{4}, data, bits, false)
	require.NoError(t, addErr)
	require.Len(t, seen.byEpoch, 2)
	data, bits = distinctAggregateBits()
	err = seen.add(seenAggregateIndex{epoch: 9, index: 8}, common.Hash{5}, data, bits, false)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
	data, bits = distinctAggregateBits()
	err = seen.lookup(seenAggregateIndex{epoch: 9, index: 8}, data, bits, false, common.Hash{})
	require.NoError(t, err)
	require.Len(t, seen.byEpoch, 2)
}

func TestSeenAggregatorsKeepThreeEpochsOnMainnet(t *testing.T) {
	seen := newSeenAggregators(validatorVoteEpochs(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
	coveringData, coveringBits := distinctAggregateBits()
	addErr := seen.add(seenAggregateIndex{epoch: 9, index: 7}, common.Hash{1}, coveringData, coveringBits, false)
	require.NoError(t, addErr)
	data, bits := distinctAggregateBits()
	addErr = seen.add(seenAggregateIndex{epoch: 11, index: 1}, common.Hash{2}, data, bits, false)
	require.NoError(t, addErr)
	data, bits = distinctAggregateBits()
	err := seen.lookup(seenAggregateIndex{epoch: 9, index: 8}, data, bits, false, common.Hash{})
	require.NoError(t, err)
	err = seen.lookup(seenAggregateIndex{epoch: 9, index: 8}, coveringData, coveringBits, false, common.Hash{})
	require.ErrorIs(t, err, ErrAggregateAlreadyCovered)
	data, bits = distinctAggregateBits()
	addErr = seen.add(seenAggregateIndex{epoch: 12, index: 1}, common.Hash{3}, data, bits, false)
	require.NoError(t, addErr)
	require.Len(t, seen.byEpoch, 2)
	err = seen.lookup(seenAggregateIndex{epoch: 9, index: 7}, coveringData, coveringBits, false, common.Hash{})
	require.NoError(t, err)
	data, bits = distinctAggregateBits()
	err = seen.add(seenAggregateIndex{epoch: 9, index: 8}, common.Hash{4}, data, bits, false)
	require.ErrorIs(t, err, ErrAggregatorAlreadyKnown)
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
	ctx, cn := context.WithCancel(context.Background())
	cn()
	syncedDataManager := synced_data.NewSyncedDataManager(cfg, true)
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	p := pool.OperationsPool{}
	p.AttestationsPool = pool.NewOperationPool[common.Bytes96, *solid.Attestation](100, "test")
	verifierCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	batchSignatureVerifier := NewBatchSignatureVerifier(verifierCtx, nil)
	go batchSignatureVerifier.Start()
	clock := headSlotClock(cfg, syncedDataManager)
	blockService := NewAggregateAndProofService(ctx, syncedDataManager, forkchoiceMock, clock, cfg, aggregateTestNetworkConfig, p, true, batchSignatureVerifier, false)
	return blockService, syncedDataManager, forkchoiceMock
}

func setupAggregateAndProofGossipTestWithConfig(t *testing.T, cfg *clparams.BeaconChainConfig) (AggregateAndProofService, *synced_data.SyncedDataManager, *mock_services.ForkChoiceStorageMock) {
	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofTestWithConfig(t, cfg)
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
	t.Helper()
	setValidAggregateSelectionProof(t, cfg, agg, s)
	agg.SignedAggregateAndProof.SetVersion(encodingVersion)
	encoded, err := agg.SignedAggregateAndProof.EncodeSSZ(nil)
	require.NoError(t, err)

	service, syncedDataManager, forkchoiceMock := setupAggregateAndProofGossipTestWithConfig(t, cfg)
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
	message := agg.SignedAggregateAndProof.Message
	data, bits := distinctAggregateBits()
	addErr := aggService.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
		epoch: message.Aggregate.Data.Target.Epoch,
		index: message.AggregatorIndex,
	}, common.Hash{0x81}, data, bits, false)
	require.NoError(t, addErr)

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
		message := agg.SignedAggregateAndProof.Message
		data, bits := distinctAggregateBits()
		addErr := aggService.(*aggregateAndProofServiceImpl).seenAggreatorIndexes.add(seenAggregateIndex{
			epoch: message.Aggregate.Data.Target.Epoch,
			index: message.AggregatorIndex,
		}, common.Hash{0x81}, data, bits, false)
		require.NoError(t, addErr)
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

func TestReplayedAggregateBansSenderOnlyWhenRejected(t *testing.T) {
	recordDuringVerification := func(record func()) {
		record = sync.OnceFunc(record)
		blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
			record()
			return false, nil
		})
	}

	tests := []struct {
		name    string
		version clparams.StateVersion
		// committeeOutOfRange sets the committee bit to the first index past the committee count.
		committeeOutOfRange bool
		// payloadIndex votes for the payload of a block from the same slot.
		payloadIndex bool
		// invalidSignature runs the real signature checks with a verifier that fails every signature.
		invalidSignature bool
		// aggregationBits replaces the default bits, which match the committee size.
		aggregationBits []byte
		// seen records the aggregate's own aggregator, or its bits for another aggregator. A record from
		// onCommitteeLookup comes after the replay's own seen check.
		seen         func(forkChoice *lateBlockForkChoice, ownAggregator, otherAggregator func())
		beforeReplay func(*aggregateAndProofServiceImpl, *lateBlockForkChoice)
		// wantErr and wantErrContains describe what ProcessMessage returns once the block is known.
		wantErr         error
		wantErrContains string
		wantBan         bool
	}{
		{
			name:                "committee index out of range",
			version:             clparams.ElectraVersion,
			committeeOutOfRange: true,
			wantErrContains:     "invalid committee index",
			wantBan:             true,
		},
		{
			name:                "already seen aggregator and committee index out of range",
			version:             clparams.ElectraVersion,
			committeeOutOfRange: true,
			seen:                func(_ *lateBlockForkChoice, ownAggregator, _ func()) { ownAggregator() },
			wantErr:             ErrAggregatorAlreadyKnown,
		},
		{
			name:                "aggregator seen during the replay and committee index out of range",
			version:             clparams.ElectraVersion,
			committeeOutOfRange: true,
			seen: func(forkChoice *lateBlockForkChoice, ownAggregator, _ func()) {
				forkChoice.onCommitteeLookup = ownAggregator
			},
			wantErr: ErrAggregatorAlreadyKnown,
		},
		{
			name:                "bits covered during the replay and committee index out of range",
			version:             clparams.ElectraVersion,
			committeeOutOfRange: true,
			seen: func(forkChoice *lateBlockForkChoice, _, otherAggregator func()) {
				forkChoice.onCommitteeLookup = otherAggregator
			},
			wantErr: ErrAggregateAlreadyCovered,
		},
		{
			name:            "one aggregation bit more than the committee size",
			version:         clparams.ElectraVersion,
			aggregationBits: []byte{1, 2},
			wantErrContains: "does not match committee size",
			wantBan:         true,
		},
		{
			name:             "invalid signature",
			version:          clparams.ElectraVersion,
			invalidSignature: true,
			wantErr:          ErrInvalidBlsSignature,
			wantBan:          true,
		},
		{
			name:             "aggregator seen during the verification of an invalid signature",
			version:          clparams.ElectraVersion,
			invalidSignature: true,
			seen:             func(_ *lateBlockForkChoice, ownAggregator, _ func()) { recordDuringVerification(ownAggregator) },
			wantErr:          ErrAggregatorAlreadyKnown,
		},
		{
			name:             "bits covered during the verification of an invalid signature",
			version:          clparams.ElectraVersion,
			invalidSignature: true,
			seen:             func(_ *lateBlockForkChoice, _, otherAggregator func()) { recordDuringVerification(otherAggregator) },
			wantErr:          ErrAggregateAlreadyCovered,
		},
		{
			name:            "payload index for a block from the same slot",
			version:         clparams.GloasVersion,
			payloadIndex:    true,
			wantErrContains: "must be 0 when block.slot == aggregate.data.slot",
			wantBan:         true,
		},
		{
			name:         "already seen aggregator and payload index for a block from the same slot",
			version:      clparams.GloasVersion,
			payloadIndex: true,
			seen:         func(_ *lateBlockForkChoice, ownAggregator, _ func()) { ownAggregator() },
			wantErr:      ErrAggregatorAlreadyKnown,
		},
		{
			name:    "finalized checkpoint is not an ancestor",
			version: clparams.ElectraVersion,
			beforeReplay: func(_ *aggregateAndProofServiceImpl, forkChoice *lateBlockForkChoice) {
				forkChoice.FinalizedCheckpointVal = solid.Checkpoint{Root: common.Hash{9}, Epoch: forkChoice.FinalizedCheckpointVal.Epoch}
			},
			wantErrContains: "invalid finalized checkpoint",
		},
		{
			name:    "not synced",
			version: clparams.ElectraVersion,
			beforeReplay: func(a *aggregateAndProofServiceImpl, _ *lateBlockForkChoice) {
				a.syncedDataManager.UnsetHeadState()
			},
			wantErr: synced_data.ErrNotSynced,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agg, s := getAggregateAndProofAndStateForVersion(t, tt.version)
			cfg := forkBoundaryConfig(tt.version)
			require.Equal(t, tt.version, cfg.GetCurrentStateVersion(s.Slot()/cfg.SlotsPerEpoch))
			agg.Receiver = &sentinelproto.Peer{Pid: "sender"}
			message := agg.SignedAggregateAndProof.Message
			aggregate := message.Aggregate
			data := aggregate.Data
			if tt.committeeOutOfRange {
				committeeCount := s.CommitteeCount(data.Target.Epoch)
				require.Less(t, committeeCount, cfg.MaxCommitteesPerSlot)
				aggregate.CommitteeBits = solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
				require.NoError(t, aggregate.CommitteeBits.SetBitAt(int(committeeCount), true))
			}
			blockSlot := data.Slot - 1
			if tt.payloadIndex {
				data.CommitteeIndex = 1
				blockSlot = data.Slot
			}
			if tt.aggregationBits != nil {
				aggregate.AggregationBits = solid.BitlistFromBytes(tt.aggregationBits, 2048)
			}
			if tt.invalidSignature {
				setValidAggregateSelectionProof(t, &cfg, agg, s)
				saveSignatureGlobals(t)
				blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return false, nil })
			}

			syncedData := synced_data.NewSyncedDataManager(&cfg, true)
			require.NoError(t, syncedData.OnHeadState(s))
			forkChoiceMock := mock_services.NewForkChoiceStorageMock(t)
			forkChoiceMock.FinalizedCheckpointVal = s.FinalizedCheckpoint()
			forkChoiceMock.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
			forkChoiceMock.Ancestors[data.Slot] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
			forkChoiceMock.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: blockSlot}
			forkChoice := &lateBlockForkChoice{ForkChoiceStorageMock: forkChoiceMock, root: data.BeaconBlockRoot}

			sentinel := &recordingBanSentinel{banned: make(chan string, 2)}
			verifier := NewBatchSignatureVerifier(t.Context(), sentinel)
			verifier.Start()
			opPool := pool.OperationsPool{AttestationsPool: pool.NewOperationPool[common.Bytes96, *solid.Attestation](100, "test")}
			// A cancelled service context stops the replay loop, so the test runs the replays itself.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			// The clock stays at the aggregate's slot when the head state is unset.
			service := NewAggregateAndProofService(ctx, syncedData, forkChoice, clockAtSlot(&cfg, s.Slot(), 0), &cfg,
				aggregateTestNetworkConfig, opPool, true, verifier, false).(*aggregateAndProofServiceImpl)
			service.test = !tt.invalidSignature

			err := service.ProcessMessage(t.Context(), nil, agg)
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorContains(t, err, "block not seen")

			record := func(otherAggregator bool) func() {
				return func() { recordSeenAggregate(t, service, message, otherAggregator) }
			}
			if tt.seen != nil {
				tt.seen(forkChoice, record(false), record(true))
			}
			if tt.beforeReplay != nil {
				tt.beforeReplay(service, forkChoice)
			}
			forkChoice.arrived.Store(true)
			banned := replayArrivedBans(t, service.awaitingBlock, verifier, sentinel)
			if tt.wantBan {
				require.Equal(t, []string{"sender"}, banned)
			} else {
				require.Empty(t, banned)
			}

			forkChoice.onCommitteeLookup = nil
			err = service.ProcessMessage(t.Context(), nil, agg)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
			if tt.wantErrContains != "" {
				require.ErrorContains(t, err, tt.wantErrContains)
			}
			require.Equal(t, !tt.wantBan, serviceinterface.IsIgnore(err), "IGNORE result: %v", err)
		})
	}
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

func TestAggregateAndProofCommitteeIndexOutOfRangeOrder(t *testing.T) {
	denebCfg := clparams.MainnetBeaconConfig
	denebCfg.AltairForkEpoch = 0
	denebCfg.BellatrixForkEpoch = 0
	denebCfg.CapellaForkEpoch = 0
	denebCfg.DenebForkEpoch = 0
	electraCfg := denebCfg
	electraCfg.ElectraForkEpoch = 0
	smallLimitCfg := denebCfg
	smallLimitCfg.MaxCommitteesPerSlot = 4
	const (
		firstInvalidIndex = 1 // the state has one committee per slot
		impossible        = 64
	)
	for _, tc := range []struct {
		name       string
		cfg        *clparams.BeaconChainConfig
		epochDelta uint64 // moves the aggregate past the head epoch
		nowSlot    uint64 // 0 is the slot of the aggregate
		index      uint64
		seen       bool
		noBlock    bool
		ignored    bool
		wantErr    error
		wantText   string // for the only error without a sentinel
	}{
		{name: "impossible index", cfg: &denebCfg, index: impossible, wantErr: errCommitteeIndexOutOfRange},
		{name: "first invalid index", cfg: &denebCfg, index: firstInvalidIndex, wantErr: errCommitteeIndexOutOfRange},
		{name: "first invalid index in electra", cfg: &electraCfg, index: firstInvalidIndex, wantErr: errCommitteeIndexOutOfRange},
		{name: "future slot and impossible index", cfg: &denebCfg, nowSlot: 150, index: impossible, wantErr: errCommitteeIndexOutOfRange},
		{name: "future slot and valid index", cfg: &denebCfg, nowSlot: 150, ignored: true, wantErr: errAggregateNotInPropagationRange},
		{name: "two epochs old and impossible index", cfg: &denebCfg, nowSlot: 225, index: impossible, wantErr: errCommitteeIndexOutOfRange},
		{name: "two epochs old and first invalid index", cfg: &denebCfg, nowSlot: 225, index: firstInvalidIndex, ignored: true, wantErr: errAggregateNotInPropagationRange},
		{name: "two epochs old and first invalid index in electra", cfg: &electraCfg, nowSlot: 225, index: firstInvalidIndex, ignored: true, wantErr: errAggregateNotInPropagationRange},
		{name: "two epochs old and highest protocol index", cfg: &denebCfg, nowSlot: 225, index: impossible - 1, ignored: true, wantErr: errAggregateNotInPropagationRange},
		{name: "two epochs old and impossible index with a smaller limit", cfg: &smallLimitCfg, nowSlot: 225, index: smallLimitCfg.MaxCommitteesPerSlot, wantErr: errCommitteeIndexOutOfRange},
		{name: "two epochs old and valid index", cfg: &denebCfg, nowSlot: 225, ignored: true, wantErr: errAggregateNotInPropagationRange},
		{name: "past the head state horizon and impossible index", cfg: &denebCfg, epochDelta: 2, index: impossible, wantErr: errCommitteeIndexOutOfRange},
		{name: "past the head state horizon and first invalid index", cfg: &denebCfg, epochDelta: 2, index: firstInvalidIndex, ignored: true, wantText: "epoch outside validation range"},
		{name: "two epochs old, impossible index and seen aggregator", cfg: &denebCfg, nowSlot: 225, index: impossible, seen: true, ignored: true, wantErr: ErrAggregatorAlreadyKnown},
		{name: "two epochs old, impossible index and unseen block", cfg: &denebCfg, nowSlot: 225, index: impossible, noBlock: true, ignored: true, wantErr: errAggregateNotInPropagationRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg, s := getAggregateAndProofAndState()
			message := agg.SignedAggregateAndProof.Message
			data := message.Aggregate.Data
			data.Slot += tc.epochDelta * tc.cfg.SlotsPerEpoch
			data.Target.Epoch += tc.epochDelta
			require.EqualValues(t, firstInvalidIndex, s.CommitteeCount(data.Target.Epoch))
			if tc.cfg.ElectraForkEpoch == 0 {
				message.Aggregate.CommitteeBits = solid.NewBitVector(int(tc.cfg.MaxCommitteesPerSlot))
				require.NoError(t, message.Aggregate.CommitteeBits.SetBitAt(int(tc.index), true))
			} else {
				data.CommitteeIndex = tc.index
			}
			nowSlot := tc.nowSlot
			if nowSlot == 0 {
				nowSlot = data.Slot
			}

			aggService, sd, fcu := setupAggregateAndProofTestWithConfig(t, tc.cfg)
			impl := aggService.(*aggregateAndProofServiceImpl)
			impl.ethClock = clockAtSlot(tc.cfg, nowSlot, 0)
			require.NoError(t, sd.OnHeadState(s))
			fcu.HighestSeenVal = s.Slot() + 1 // a later block was selected, so the horizon is the next epoch
			if !tc.noBlock {
				fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{}
			}
			if tc.seen {
				seenData, bits := distinctAggregateBits()
				key := seenAggregateIndex{epoch: data.Target.Epoch, index: message.AggregatorIndex}
				require.NoError(t, impl.seenAggreatorIndexes.add(key, common.Hash{1}, seenData, bits, false))
			}

			err := aggService.ProcessMessage(t.Context(), nil, agg)
			if tc.wantText != "" {
				require.ErrorContains(t, err, tc.wantText)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.Equal(t, tc.ignored, errors.Is(err, ErrIgnore), "IGNORE result: %v", err)
			require.Empty(t, impl.awaitingBlock.byRoot)
		})
	}
}

// An API caller must learn that the aggregate cannot be published, even if the node knows the aggregator or the votes.
func TestAggregateAndProofFromAPIOutsideGossipSlotWindow(t *testing.T) {
	for _, tc := range []struct {
		name            string
		aggregatorDelta uint64
		known           error
	}{
		{name: "known aggregator", known: ErrAggregatorAlreadyKnown},
		{name: "covered votes", aggregatorDelta: 1, known: ErrAggregateAlreadyCovered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg, s := getAggregateAndProofAndState()
			message := agg.SignedAggregateAndProof.Message
			data := message.Aggregate.Data
			aggService, sd, _ := setupAggregateAndProofTest(t)
			impl := aggService.(*aggregateAndProofServiceImpl)
			require.NoError(t, sd.OnHeadState(s))
			dataRoot, err := data.HashSSZ()
			require.NoError(t, err)
			key := seenAggregateIndex{epoch: data.Target.Epoch, index: message.AggregatorIndex + tc.aggregatorDelta}
			require.NoError(t, impl.seenAggreatorIndexes.add(key, common.Hash{1}, seenAggregateData{root: dataRoot}, message.Aggregate.AggregationBits.Bytes(), false))
			impl.ethClock = clockAtSlot(impl.beaconCfg, data.Slot+3*impl.beaconCfg.SlotsPerEpoch, 0)

			require.ErrorIs(t, aggService.ProcessMessage(t.Context(), nil, agg), tc.known)
			agg.ImmediateProcess = true
			err = aggService.ProcessMessage(t.Context(), nil, agg)
			require.ErrorIs(t, err, errAggregateNotInPropagationRange)
			require.ErrorIs(t, err, ErrIgnore)
			require.NotErrorIs(t, err, tc.known)
		})
	}
}

// headViewArrivalForkChoice imports the late block while the service reads the head state.
type headViewArrivalForkChoice struct {
	*lateBlockForkChoice
	committeeComputed bool
}

func (f *headViewArrivalForkChoice) HighestSeen() uint64 {
	f.arrived.Store(true)
	return f.lateBlockForkChoice.HighestSeen()
}

func (f *headViewArrivalForkChoice) HeadStateHasTargetShuffling(headState *state.CachingBeaconState, headRoot common.Hash, target solid.Checkpoint) bool {
	f.committeeComputed = true
	return f.lateBlockForkChoice.HeadStateHasTargetShuffling(headState, headRoot, target)
}

func TestAggregateAndProofBlockArrivesDuringHeadStateView(t *testing.T) {
	for _, tc := range []struct {
		name           string
		fork           clparams.StateVersion
		committeeIndex int
		wantErr        error
	}{
		{name: "valid index", fork: clparams.GloasVersion},
		{name: "first invalid index", fork: clparams.GloasVersion, committeeIndex: 1, wantErr: errCommitteeIndexOutOfRange},
		{name: "index above protocol limit", fork: clparams.DenebVersion, committeeIndex: 64, wantErr: errCommitteeIndexOutOfRange},
	} {
		for _, immediate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/immediate=%t", tc.name, immediate), func(t *testing.T) {
				cfg := forkBoundaryConfig(tc.fork)
				agg, s := getAggregateAndProofAndState()
				agg.ImmediateProcess = immediate
				aggregate := agg.SignedAggregateAndProof.Message.Aggregate
				data := aggregate.Data
				if tc.fork >= clparams.ElectraVersion {
					aggregate.CommitteeBits = solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
					require.NoError(t, aggregate.CommitteeBits.SetBitAt(tc.committeeIndex, true))
				} else {
					data.CommitteeIndex = uint64(tc.committeeIndex)
				}

				service, sd, fcu := setupAggregateAndProofTestWithConfig(t, &cfg)
				impl := service.(*aggregateAndProofServiceImpl)
				require.NoError(t, sd.OnHeadState(s))
				fcu.FinalizedCheckpointVal = s.FinalizedCheckpoint()
				fcu.Ancestors[s.FinalizedCheckpoint().Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: s.FinalizedCheckpoint().Root}
				fcu.Ancestors[data.Target.Epoch*cfg.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
				fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
				fc := &headViewArrivalForkChoice{lateBlockForkChoice: &lateBlockForkChoice{ForkChoiceStorageMock: fcu, root: data.BeaconBlockRoot}}
				impl.forkchoiceStore = fc

				err := service.ProcessMessage(t.Context(), nil, agg)
				require.ErrorIs(t, err, tc.wantErr)
				require.NotErrorIs(t, err, ErrIgnore)
				require.Empty(t, impl.awaitingBlock.byRoot)
				require.Equal(t, uint64(tc.committeeIndex) < cfg.MaxCommitteesPerSlot, fc.committeeComputed)
			})
		}
	}
}

func TestAggregateAndProofWrongTargetEpochIsRejectedWhenBlockArrivesDuringHeadStateView(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	service, sd, fcu := setupAggregateAndProofGossipTestWithConfig(t, &clparams.MainnetBeaconConfig)
	require.NoError(t, sd.OnHeadState(s))
	data := agg.SignedAggregateAndProof.Message.Aggregate.Data
	data.Target.Epoch++
	fcu.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	service.(*aggregateAndProofServiceImpl).forkchoiceStore = &headViewArrivalForkChoice{
		lateBlockForkChoice: &lateBlockForkChoice{ForkChoiceStorageMock: fcu, root: data.BeaconBlockRoot},
	}

	err := service.ProcessMessage(t.Context(), nil, agg)
	require.EqualError(t, err, "invalid target epoch in aggregate and proof")
}

func TestAggregateAndProofSecondAggregateOfAnAggregatorInOneBatchIsIgnored(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	cfg := clparams.MainnetBeaconConfig
	agg, s := getAggregateAndProofAndState()
	epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
	version := cfg.GetCurrentStateVersion(epoch)
	service, encoded := setupValidAggregateGossipMessage(t, &cfg, agg, s, version)
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	impl := service.(*aggregateAndProofServiceImpl)
	impl.batchSignatureVerifier = verifier
	votes := &attestingIndicesRecorder{ForkChoiceStorageMock: impl.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)}
	impl.forkchoiceStore = votes
	second, err := service.DecodeGossipMessage("peer", encoded, version)
	require.NoError(t, err)
	second.SignedAggregateAndProof.Signature[0] ^= 1
	second.SignedAggregateAndProof.Message.Aggregate.Signature[0] ^= 1

	errs := processInOneBatch(t, verifier, verifier.aggregateProofVerify,
		func() error { return service.ProcessMessage(context.Background(), nil, agg) },
		func() error { return service.ProcessMessage(context.Background(), nil, second) },
	)
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], ErrIgnore, "a second aggregate of the aggregator for the epoch must not be accepted")
	require.ErrorIs(t, errs[1], ErrAggregatorAlreadyKnown)
	require.Len(t, votes.calls(), 1)
	require.True(t, impl.opPool.AttestationsPool.Has(agg.SignedAggregateAndProof.Message.Aggregate.Signature))
	require.False(t, impl.opPool.AttestationsPool.Has(second.SignedAggregateAndProof.Message.Aggregate.Signature))
}

func TestAggregateAndProofImmediateClaimLostDuringVerification(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sameRoot bool
		want     error
	}{
		{"same aggregate", true, ErrAggregatorAlreadySeen},
		{"other aggregate", false, ErrAggregatorAlreadyKnown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveSignatureGlobals(t)
			cfg := clparams.MainnetBeaconConfig
			agg, s := getAggregateAndProofAndState()
			epoch := agg.SignedAggregateAndProof.Message.Aggregate.Data.Slot / cfg.SlotsPerEpoch
			service, _ := setupValidAggregateGossipMessage(t, &cfg, agg, s, cfg.GetCurrentStateVersion(epoch))
			digest, err := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg).ComputeForkDigest(epoch)
			require.NoError(t, err)
			agg.ImmediateProcess = true
			agg.TopicForkDigest = &digest
			impl := service.(*aggregateAndProofServiceImpl)
			winner, err := agg.SignedAggregateAndProof.HashSSZ()
			require.NoError(t, err)
			if !tc.sameRoot {
				winner = common.Hash{0xee}
			}
			key := seenAggregateIndex{
				epoch: agg.SignedAggregateAndProof.Message.Aggregate.Data.Target.Epoch,
				index: agg.SignedAggregateAndProof.Message.AggregatorIndex,
			}
			blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) {
				data, bits := distinctAggregateBits()
				addErr := impl.seenAggreatorIndexes.add(key, winner, data, bits, true)
				require.NoError(t, addErr)
				return true, nil
			})

			err = service.ProcessMessage(context.Background(), nil, agg)
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func attestingIndices(n int) []uint64 {
	indices := make([]uint64, n)
	for i := range indices {
		indices[i] = uint64(i)
	}
	return indices
}

func TestAggregateMessageSignatureMatchesCompressedAggregate(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	indices := attestingIndices(64)
	pks := make([][]byte, len(indices))
	for i, index := range indices {
		pk, err := s.ValidatorPublicKey(int(index))
		require.NoError(t, err)
		pks[i] = pk
	}
	want, err := bls.AggregatePublickKeys(pks)
	require.NoError(t, err)

	_, _, key, err := AggregateMessageSignature(s, agg.SignedAggregateAndProof, indices)
	require.NoError(t, err)
	require.Equal(t, want, bls.CompressPublicKey(key))
}

func TestGetSignaturesOnAggregatePassesDecodedAggregateKey(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	data, err := GetSignaturesOnAggregate(s, agg.SignedAggregateAndProof, attestingIndices(4))
	require.NoError(t, err)
	require.Nil(t, data.Pks[2])
	require.Len(t, data.decodedPks, len(data.Signatures))
	require.Nil(t, data.decodedPks[0])
	require.Nil(t, data.decodedPks[1])
	require.NotNil(t, data.decodedPks[2])
}

func TestGetSignaturesOnAggregateRejectsInvalidParticipantKey(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	validator := s.ValidatorSet().Get(1).Clone()
	validator.SetPublicKey([48]byte(bytes.Repeat([]byte{0xff}, 48)))
	s.SetValidatorAtIndex(1, validator)

	_, err := GetSignaturesOnAggregate(s, agg.SignedAggregateAndProof, []uint64{0, 1})
	require.Error(t, err)
}

func TestGetSignaturesOnAggregateRejectsCancellingKeys(t *testing.T) {
	agg, s := getAggregateAndProofAndState()
	pk, err := s.ValidatorPublicKey(0)
	require.NoError(t, err)
	affine := new(blst.P1Affine).Uncompress(pk)
	require.NotNil(t, affine)
	validator := s.ValidatorSet().Get(1).Clone()
	validator.SetPublicKey([48]byte(new(blst.P1).Sub(affine).ToAffine().Compress()))
	s.SetValidatorAtIndex(1, validator)

	_, err = GetSignaturesOnAggregate(s, agg.SignedAggregateAndProof, []uint64{0, 1})
	require.ErrorIs(t, err, bls.ErrInfinitePublicKey)
}
