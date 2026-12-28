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
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
)

func TestExecutionPayloadServiceBusyAdmissionFloodDoesNotFillPendingQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		blockRoot := common.Hash{1}
		fcu.Blocks[blockRoot] = newTestGloasBlock(testEnvelopeSlot, 1)
		owner, err := fcu.EnvelopeGossipAdmissions.Claim(t.Context(), blockRoot, 1)
		require.NoError(t, err)
		waiterDone := make(chan struct{})
		go func() {
			defer close(waiterDone)
			token, err := fcu.EnvelopeGossipAdmissions.Claim(t.Context(), blockRoot, 1)
			if err == nil {
				fcu.EnvelopeGossipAdmissions.Finish(token, false)
			}
		}()
		defer func() {
			fcu.EnvelopeGossipAdmissions.Finish(owner, false)
			<-waiterDone
		}()
		synctest.Wait()

		for i := range maxPendingEnvelopes + 1 {
			forged := newTestSignedEnvelope(testEnvelopeSlot, blockRoot, 1)
			forged.Message.Payload.GasUsed = uint64(i + 1)
			err := service.ProcessMessage(t.Context(), nil, forged)
			require.ErrorIs(t, err, ErrIgnore)
		}
		require.Zero(t, impl.pending.count.Load())
		require.Zero(t, impl.pendingBytes.Load())

		unknownRoot := common.Hash{2}
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, unknownRoot, 2)), ErrIgnore)
		require.Equal(t, int32(1), impl.pending.count.Load())
	})
}

func TestExecutionPayloadServiceImportsSignedEnvelopeAfterForgedCopiesHoldAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		blockRoot := common.Hash{1}
		fcu.Blocks[blockRoot] = newTestGloasBlock(testEnvelopeSlot, 1)
		signed := newTestSignedEnvelope(testEnvelopeSlot, blockRoot, 1)
		release := make(chan struct{})
		fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
			if envelope.Signature == signed.Signature {
				return nil
			}
			<-release
			return errors.New("invalid signature")
		}
		verdicts := make(chan error, 2)
		for i := range 2 {
			forged := signEnvelope(newTestSignedEnvelope(testEnvelopeSlot, blockRoot, 1), testEnvelopeKey("builder", i+2))
			go func() { verdicts <- service.ProcessMessage(t.Context(), nil, forged) }()
		}
		synctest.Wait()

		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, signed), ErrIgnore)
		close(release)
		for range 2 {
			require.ErrorIs(t, <-verdicts, forkchoice.ErrInvalidExecutionPayloadEnvelope)
		}
		impl.pending.processPending(t.Context())
		synctest.Wait()

		require.True(t, fcu.HasEnvelope(blockRoot), "the signed envelope is lost")
		require.Zero(t, impl.pending.count.Load())
	})
}

func TestExecutionPayloadServiceQueuesBusySelfBuildEnvelopeOfPreviousEpoch(t *testing.T) {
	const proposer = 3
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.Hash{1}
	slot := testEnvelopeSlot - clparams.MainnetBeaconConfig.SlotsPerEpoch
	block := newTestGloasBlock(slot, clparams.BuilderIndexSelfBuild)
	block.Block.ProposerIndex = proposer
	fcu.Blocks[blockRoot] = block
	fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
	}

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, slot, blockRoot, proposer+1)), ErrIgnore)
	require.Zero(t, service.(*executionPayloadService).pending.count.Load())
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newSignedSelfBuildEnvelope(t, slot, blockRoot, proposer)), ErrIgnore)
	require.Equal(t, int32(1), service.(*executionPayloadService).pending.count.Load())
}

func TestExecutionPayloadServiceQueuesBusyEnvelopeOfExitedBuilder(t *testing.T) {
	const builder = 1
	head := newTestEnvelopeHeadState()
	head.GetBuilders().Get(builder).WithdrawableEpoch = 1
	fcu := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newSyncedDataWithHead(t, head), fcu, newTestEnvelopeClock(testEnvelopeSlot), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), nil)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()
	fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
	}
	knownRoot, unknownRoot := common.Hash{1}, common.Hash{2}
	fcu.Blocks[knownRoot] = newTestGloasBlock(testEnvelopeSlot, builder)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, unknownRoot, builder)), ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, knownRoot, builder)), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
}

func TestExecutionPayloadServiceIgnoresBusyEnvelopeWhenHeadMapsBuilderIndexToAnotherKey(t *testing.T) {
	const builder = 1
	head := newTestEnvelopeHeadState()
	head.GetBuilders().Get(builder).Pubkey = testEnvelopePubkey(testEnvelopeKey("builder", builder+1))
	fcu := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newSyncedDataWithHead(t, head), fcu, newTestEnvelopeClock(testEnvelopeSlot), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), nil)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()
	fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
	}
	blockRoot := common.Hash{1}
	fcu.Blocks[blockRoot] = newTestGloasBlock(testEnvelopeSlot, builder)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(testEnvelopeSlot, blockRoot, builder)), ErrIgnore)
	require.Zero(t, impl.pending.count.Load())
}

func TestExecutionPayloadServiceRejectsBusyEnvelopeThatDoesNotMatchItsBlock(t *testing.T) {
	const builder = 1
	for name, change := range map[string]func(*cltypes.ExecutionPayloadEnvelope){
		"slot":        func(envelope *cltypes.ExecutionPayloadEnvelope) { envelope.Payload.SlotNumber-- },
		"block hash":  func(envelope *cltypes.ExecutionPayloadEnvelope) { envelope.Payload.BlockHash = common.Hash{9} },
		"parent root": func(envelope *cltypes.ExecutionPayloadEnvelope) { envelope.ParentBeaconBlockRoot = common.Hash{9} },
	} {
		t.Run(name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			impl.pending.stopAndWait()
			blockRoot := common.Hash{1}
			fcu.Blocks[blockRoot] = newTestGloasBlock(testEnvelopeSlot, builder)
			fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
				return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
			}
			envelope := newTestSignedEnvelope(testEnvelopeSlot, blockRoot, builder)
			change(envelope.Message)
			signEnvelope(envelope, testEnvelopeKey("builder", builder))

			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), forkchoice.ErrInvalidExecutionPayloadEnvelope)
			require.Zero(t, impl.pending.count.Load())
		})
	}
}
