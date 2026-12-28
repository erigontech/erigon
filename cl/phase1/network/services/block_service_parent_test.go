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

package services

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func forkChoiceMock(processing *onBlockErrorStore) *mock_services.ForkChoiceStorageMock {
	return processing.ForkChoiceStorage.(*mock_services.ForkChoiceStorageMock)
}

func TestBlockServiceGossipIgnoresChildOfInvalidatedGrandparentPayload(t *testing.T) {
	service, block, processing, _ := newFuluColumnGossipFixture(t)
	store := forkChoiceMock(processing)
	parentRoot := block.Block.ParentRoot
	grandparentRoot := common.Hash{0x61}
	parentHeader := store.Headers[parentRoot]
	store.Headers[grandparentRoot] = &cltypes.BeaconBlockHeader{Slot: parentHeader.Slot - 1}
	parentHeader.ParentRoot = grandparentRoot
	store.InvalidBlocks = map[common.Hash]struct{}{grandparentRoot: {}}
	store.PayloadStatusByRootMap[parentRoot] = execution_client.PayloadStatusNotValidated

	err := service.ProcessMessage(t.Context(), nil, block)
	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, processing.calls.Load())
	require.Zero(t, scheduledBlockCount(t, service))
}

func TestBlockServiceGossipAncestorWalkStopsOnlyAtValidPayload(t *testing.T) {
	for name, tc := range map[string]struct {
		parentStatus    *execution_client.PayloadStatus
		wantInvalidated bool
	}{
		"unseen status is walked through": {wantInvalidated: true},
		"validated parent ends the walk":  {parentStatus: new(execution_client.PayloadStatus(execution_client.PayloadStatusValidated))},
	} {
		t.Run(name, func(t *testing.T) {
			service, block, processing, _ := newFuluColumnGossipFixture(t)
			store := forkChoiceMock(processing)
			parentRoot := block.Block.ParentRoot
			grandparentRoot := common.Hash{0x61}
			parentHeader := store.Headers[parentRoot]
			store.Headers[grandparentRoot] = &cltypes.BeaconBlockHeader{Slot: parentHeader.Slot - 1}
			parentHeader.ParentRoot = grandparentRoot
			store.InvalidBlocks = map[common.Hash]struct{}{grandparentRoot: {}}
			if tc.parentStatus != nil {
				store.PayloadStatusByRootMap[parentRoot] = *tc.parentStatus
			}

			require.Equal(t, tc.wantInvalidated, service.isParentPayloadInvalidated(parentRoot, parentHeader, 0))
		})
	}
}

func TestBlockServiceGossipParentThatFailedValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		processed  bool
		wantIgnore bool
	}{
		"payload not processed":                   {},
		"payload processed, status cache evicted": {processed: true, wantIgnore: true},
	} {
		t.Run(name, func(t *testing.T) {
			service, block, processing, _ := newFuluColumnGossipFixture(t)
			store := forkChoiceMock(processing)
			parentRoot := block.Block.ParentRoot
			delete(store.Headers, parentRoot)
			store.InvalidBlocks = map[common.Hash]struct{}{parentRoot: {}}
			if tc.processed {
				store.ProcessedPayloads = map[common.Hash]struct{}{parentRoot: {}}
			}

			err := service.ProcessMessage(t.Context(), nil, block)
			require.Error(t, err)
			require.Equal(t, tc.wantIgnore, errors.Is(err, ErrIgnore))
			require.Zero(t, processing.calls.Load())
			require.Zero(t, scheduledBlockCount(t, service))
		})
	}
}

func TestBlockServiceGossipInvalidatedParentPayload(t *testing.T) {
	for name, tc := range map[string]struct {
		version    clparams.StateVersion
		offset     uint64
		wantIgnore bool
	}{
		"fulu ignores":                           {version: clparams.FuluVersion, offset: 1, wantIgnore: true},
		"electra ignores":                        {version: clparams.ElectraVersion, offset: 1, wantIgnore: true},
		"capella ignores":                        {version: clparams.CapellaVersion, offset: 1, wantIgnore: true},
		"electra ignores with correct timestamp": {version: clparams.ElectraVersion, wantIgnore: true},
	} {
		t.Run(name, func(t *testing.T) {
			service, block, processing, _ := newColumnGossipFixture(t, tc.version, tc.offset)
			forkChoiceMock(processing).PayloadStatusByRootMap[block.Block.ParentRoot] = execution_client.PayloadStatusInvalidated

			err := service.ProcessMessage(t.Context(), nil, block)
			require.Error(t, err)
			require.Equal(t, tc.wantIgnore, errors.Is(err, ErrIgnore))
			require.Zero(t, processing.calls.Load())
			require.Zero(t, scheduledBlockCount(t, service))
		})
	}
}

func TestBlockServiceGossipWrongTimestampWithUnknownParentIsRetried(t *testing.T) {
	service, block, processing, _ := newColumnGossipFixture(t, clparams.FuluVersion, 1)
	delete(forkChoiceMock(processing).Headers, block.Block.ParentRoot)

	err := service.ProcessMessage(t.Context(), nil, block)
	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, processing.calls.Load())
	require.Equal(t, 1, scheduledBlockCount(t, service))
}

func newPreMergeGossipFixture(t *testing.T, version clparams.StateVersion, mutate func(*cltypes.SignedBeaconBlock)) (*blockService, *cltypes.SignedBeaconBlock) {
	t.Helper()
	blocks, pre, _ := tests.GetBellatrixRandom()
	source, err := pre.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.TransitionState(source, blocks[0], nil, false))
	cfg := *source.BeaconConfig()
	cfg.AltairForkEpoch = cfg.FarFutureEpoch
	cfg.BellatrixForkEpoch = cfg.FarFutureEpoch
	if version >= clparams.AltairVersion {
		cfg.AltairForkEpoch = 0
	}
	if version >= clparams.BellatrixVersion {
		cfg.BellatrixForkEpoch = 0
	}
	cfg.CapellaForkEpoch = cfg.FarFutureEpoch
	cfg.DenebForkEpoch = cfg.FarFutureEpoch
	cfg.ElectraForkEpoch = cfg.FarFutureEpoch
	cfg.FuluForkEpoch = cfg.FarFutureEpoch
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	if version >= clparams.CapellaVersion {
		cfg.CapellaForkEpoch = 0
	}
	cfg.InitializeForkSchedule()
	encoded, err := source.EncodeSSZ(nil)
	require.NoError(t, err)
	parentState := state.New(&cfg)
	require.NoError(t, parentState.DecodeSSZ(encoded, int(clparams.BellatrixVersion)))
	parentState.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(clparams.BellatrixVersion))
	require.False(t, state.IsMergeTransitionComplete(parentState))

	parentSlot := parentState.Slot()
	childSlot := parentSlot + 1
	proposerState, err := parentState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(proposerState, childSlot))
	proposerIndex, err := proposerState.GetBeaconProposerIndexForSlot(childSlot)
	require.NoError(t, err)
	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	validatorView, err := parentState.ValidatorForValidatorIndex(int(proposerIndex))
	require.NoError(t, err)
	validator := validatorView.Clone()
	var publicKey [48]byte
	copy(publicKey[:], bls.CompressPublicKey(privateKey.PublicKey()))
	validator.SetPublicKey(publicKey)
	parentState.SetValidatorAtIndex(int(proposerIndex), validator)

	parent := cltypes.NewSignedBeaconBlock(&cfg, clparams.BellatrixVersion)
	parent.Block.Slot = parentSlot
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(&cfg, version)
	block.Block.Slot = childSlot
	block.Block.ProposerIndex = proposerIndex
	block.Block.ParentRoot = parentRoot
	mutate(block)
	domain, err := parentState.GetDomain(cfg.DomainBeaconProposer, childSlot/cfg.SlotsPerEpoch)
	if version > clparams.BellatrixVersion {
		forkVersion := utils.Uint32ToBytes4(uint32(cfg.GetForkVersionByVersion(version)))
		domain, err = fork.ComputeDomain(cfg.DomainBeaconProposer[:], forkVersion, parentState.GenesisValidatorsRoot())
	}
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	copy(block.Signature[:], privateKey.Sign(signingRoot[:]).Bytes())

	ctrl := gomock.NewController(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, syncedData.OnHeadState(parentState))
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(childSlot).AnyTimes()
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	store := mock_services.NewForkChoiceStorageMock(t)
	store.Headers[parentRoot] = parent.SignedBeaconBlockHeader().Header.Copy()
	store.Blocks[parentRoot] = parent
	store.StateAtBlockRootVal[parentRoot] = parentState
	return newBlockService(db, store, syncedData, clock, &cfg, beaconevents.NewEventEmitter()), block
}

func TestBlockServiceGossipPreMergeBellatrixTimestamp(t *testing.T) {
	t.Run("non-default payload with zero block hash and wrong timestamp is rejected", func(t *testing.T) {
		service, block := newPreMergeGossipFixture(t, clparams.BellatrixVersion, func(block *cltypes.SignedBeaconBlock) {
			block.Block.Body.ExecutionPayload.Time = 1
		})
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "invalid execution payload timestamp")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("default payload is not checked", func(t *testing.T) {
		service, block := newPreMergeGossipFixture(t, clparams.BellatrixVersion, func(*cltypes.SignedBeaconBlock) {})
		require.NoError(t, service.validateGossip(t.Context(), block, nil))
	})
}

func TestBlockServiceGossipPreMergeCapellaChecksTimestamp(t *testing.T) {
	service, block := newPreMergeGossipFixture(t, clparams.CapellaVersion, func(*cltypes.SignedBeaconBlock) {})

	err := service.validateGossip(t.Context(), block, nil)
	require.ErrorContains(t, err, "invalid execution payload timestamp")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestBlockServiceGossipPreMergeBellatrixDoesNotIgnoreInvalidatedParentWithoutExecution(t *testing.T) {
	service, block := newPreMergeGossipFixture(t, clparams.BellatrixVersion, func(*cltypes.SignedBeaconBlock) {})
	service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock).PayloadStatusByRootMap[block.Block.ParentRoot] = execution_client.PayloadStatusInvalidated

	require.NoError(t, service.validateGossip(t.Context(), block, nil))
}

func TestBlockServiceGossipBellatrixParentThatFailedValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate       func(*cltypes.SignedBeaconBlock)
		parentStatus execution_client.PayloadStatus
		unprocessed  bool
		wantIgnore   bool
	}{
		"execution disabled rejects a processed payload": {mutate: func(*cltypes.SignedBeaconBlock) {}},
		"execution disabled rejects an invalidated payload": {
			mutate:       func(*cltypes.SignedBeaconBlock) {},
			parentStatus: execution_client.PayloadStatusInvalidated,
		},
		"execution disabled ignores a parent that was never validated": {
			mutate:       func(*cltypes.SignedBeaconBlock) {},
			parentStatus: execution_client.PayloadStatusInvalidated,
			unprocessed:  true,
			wantIgnore:   true,
		},
		"execution enabled ignores an invalidated payload": {
			mutate:       func(block *cltypes.SignedBeaconBlock) { block.Block.Body.ExecutionPayload.Time = 1 },
			parentStatus: execution_client.PayloadStatusInvalidated,
			wantIgnore:   true,
		},
		"execution enabled ignores a processed payload": {
			mutate:     func(block *cltypes.SignedBeaconBlock) { block.Block.Body.ExecutionPayload.Time = 1 },
			wantIgnore: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			service, block := newPreMergeGossipFixture(t, clparams.BellatrixVersion, tc.mutate)
			store := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
			parentRoot := block.Block.ParentRoot
			justifiedRoot := common.Hash{0x63}
			store.JustifiedCheckpointVal = solid.Checkpoint{Root: justifiedRoot}
			store.StateAtBlockRootVal[justifiedRoot] = store.StateAtBlockRootVal[parentRoot]
			delete(store.Headers, parentRoot)
			store.InvalidBlocks = map[common.Hash]struct{}{parentRoot: {}}
			if !tc.unprocessed {
				store.ProcessedPayloads = map[common.Hash]struct{}{parentRoot: {}}
			}
			store.PayloadStatusByRootMap[parentRoot] = tc.parentStatus

			err := service.validateGossip(t.Context(), block, nil)
			require.Error(t, err)
			require.Equal(t, tc.wantIgnore, errors.Is(err, ErrIgnore))
		})
	}
}

func TestBlockServiceGossipPreBellatrixParentThatFailedValidationIsRejected(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		t.Run(version.String(), func(t *testing.T) {
			service, block := newPreMergeGossipFixture(t, version, func(*cltypes.SignedBeaconBlock) {})
			store := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
			parentRoot := block.Block.ParentRoot
			delete(store.Headers, parentRoot)
			store.InvalidBlocks = map[common.Hash]struct{}{parentRoot: {}}
			store.ProcessedPayloads = map[common.Hash]struct{}{parentRoot: {}}

			err := service.validateGossip(t.Context(), block, nil)
			require.ErrorContains(t, err, "failed validation")
			require.NotErrorIs(t, err, ErrIgnore)
		})
	}
}

func TestBlockServiceGossipBellatrixJustifiedStateLookupFailureIsIgnored(t *testing.T) {
	service, block := newPreMergeGossipFixture(t, clparams.BellatrixVersion, func(*cltypes.SignedBeaconBlock) {})
	store := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
	parentRoot := block.Block.ParentRoot
	store.JustifiedCheckpointVal = solid.Checkpoint{Root: common.Hash{0x64}}
	delete(store.Headers, parentRoot)
	store.InvalidBlocks = map[common.Hash]struct{}{parentRoot: {}}

	err := service.validateGossip(t.Context(), block, nil)
	require.ErrorIs(t, err, ErrIgnore)
}
