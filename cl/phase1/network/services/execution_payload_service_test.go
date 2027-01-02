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
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	gossipmock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

func newTestEnvelopeClock(currentSlot uint64) eth_clock.EthereumClock {
	cfg := &clparams.MainnetBeaconConfig
	now := time.Unix(int64(currentSlot*cfg.SecondsPerSlot), 0)
	return eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time { return now })
}

func setupExecutionPayloadService(t *testing.T) (ExecutionPayloadService, *mock_services.ForkChoiceStorageMock) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, beaconevents.NewEventEmitter(), nil)
	service.(*executionPayloadService).pending.stopAndWait()
	return service, forkchoiceMock
}

type pendingHoldSeenObserver struct {
	*mock_services.ForkChoiceStorageMock
	service      *executionPayloadService
	seenKey      seenEnvelopeKey
	seenAtBegins []bool
}

func (f *pendingHoldSeenObserver) BeginPendingPayloadEnvelope(blockRoot common.Hash) func() {
	if blockRoot == f.seenKey.beaconBlockRoot {
		f.seenAtBegins = append(f.seenAtBegins, f.service.seenEnvelopesCache.Contains(f.seenKey))
	}
	return f.ForkChoiceStorageMock.BeginPendingPayloadEnvelope(blockRoot)
}

func requireEnvelopeImportKeptSeen(t *testing.T, fcu *mock_services.ForkChoiceStorageMock, blockRoot common.Hash, builderIndex uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(ctx, blockRoot, builderIndex)
	require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
}

func requireEnvelopeImportReleased(t *testing.T, fcu *mock_services.ForkChoiceStorageMock, blockRoot common.Hash, builderIndex uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	token, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(ctx, blockRoot, builderIndex)
	require.NoError(t, err)
	fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
}

func receiveWithTimeout[T any](t *testing.T, ch <-chan T, message string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal(message)
		var zero T
		return zero
	}
}

func newTestSignedEnvelope(slot uint64, blockRoot common.Hash, builderIndex uint64) *cltypes.SignedExecutionPayloadEnvelope {
	envelope := cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)
	envelope.BeaconBlockRoot = blockRoot
	envelope.BuilderIndex = builderIndex
	// Initialize Eth1Block fields needed for HashSSZ
	if envelope.Payload != nil {
		envelope.Payload.SlotNumber = slot
		envelope.Payload.Extra = solid.NewExtraData()
		envelope.Payload.Transactions = &solid.TransactionsSSZ{}
		envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
		envelope.Payload.BlockAccessList = solid.NewByteListSSZ(clparams.MainnetBeaconConfig.MaxBytesPerTransaction)
	}
	signed := &cltypes.SignedExecutionPayloadEnvelope{
		Message:   envelope,
		Signature: common.Bytes96{},
	}
	if builderIndex < testEnvelopeBuilders {
		signEnvelope(signed, testEnvelopeKey("builder", int(builderIndex)))
	}
	return signed
}

func newTestGloasBlock(slot, builderIndex uint64, stateRoot ...common.Hash) *cltypes.SignedBeaconBlock {
	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{
		Slot: slot,
		Body: &cltypes.BeaconBody{
			Version: clparams.GloasVersion,
			SignedExecutionPayloadBid: &cltypes.SignedExecutionPayloadBid{
				Message: &cltypes.ExecutionPayloadBid{BuilderIndex: builderIndex},
			},
		},
	}}
	if len(stateRoot) != 0 {
		block.Block.StateRoot = stateRoot[0]
	}
	return block
}

func newTestGloasBlockWithBidHash(slot, builderIndex uint64, blockHash common.Hash) *cltypes.SignedBeaconBlock {
	block := newTestGloasBlock(slot, builderIndex)
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = blockHash
	return block
}

func TestExecutionPayloadServiceDecodeRejectsNonCanonicalOffsets(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	encoded, err := newTestSignedEnvelope(100, common.Hash{1}, 1).EncodeSSZ(nil)
	require.NoError(t, err)
	const signedFixedSize = 100
	const envelopeFixedSize = 80
	nonCanonical := append([]byte(nil), encoded[:signedFixedSize+envelopeFixedSize]...)
	nonCanonical = append(nonCanonical, make([]byte, 4)...)
	nonCanonical = append(nonCanonical, encoded[signedFixedSize+envelopeFixedSize:]...)
	for offset := signedFixedSize; offset < signedFixedSize+8; offset += 4 {
		binary.LittleEndian.PutUint32(nonCanonical[offset:], binary.LittleEndian.Uint32(encoded[offset:])+4)
	}

	_, err = service.DecodeGossipMessage("peer123", nonCanonical, clparams.GloasVersion)
	require.Error(t, err)
}

func oversizedExtraDataEnvelopeSSZ(t *testing.T, envelope *cltypes.SignedExecutionPayloadEnvelope) []byte {
	t.Helper()
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)

	const (
		signedMessageOffsetPosition          = 0
		messageRequestsOffsetPosition        = 4
		payloadExtraOffsetPosition           = 436
		payloadTransactionsOffsetPosition    = 504
		payloadWithdrawalsOffsetPosition     = 508
		payloadBlockAccessListOffsetPosition = 528
	)
	messageStart := int(binary.LittleEndian.Uint32(encoded[signedMessageOffsetPosition:]))
	payloadStart := messageStart + int(binary.LittleEndian.Uint32(encoded[messageStart:]))
	extraStart := payloadStart + int(binary.LittleEndian.Uint32(encoded[payloadStart+payloadExtraOffsetPosition:]))
	malformed := append([]byte{}, encoded[:extraStart]...)
	malformed = append(malformed, make([]byte, 33)...)
	malformed = append(malformed, encoded[extraStart:]...)

	for _, position := range []int{
		messageStart + messageRequestsOffsetPosition,
		payloadStart + payloadTransactionsOffsetPosition,
		payloadStart + payloadWithdrawalsOffsetPosition,
		payloadStart + payloadBlockAccessListOffsetPosition,
	} {
		offset := binary.LittleEndian.Uint32(malformed[position:])
		binary.LittleEndian.PutUint32(malformed[position:], offset+33)
	}
	return malformed
}

func TestExecutionPayloadServiceRejectsOversizedExtraDataSSZ(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	envelope := newTestSignedEnvelope(100, common.HexToHash("0x1234"), 1)

	_, err := service.DecodeGossipMessage("", oversizedExtraDataEnvelopeSSZ(t, envelope), clparams.GloasVersion)
	require.Error(t, err)
}

func TestExecutionPayloadServiceRejectsUnsupportedEnvelopeVersions(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	encoded, err := newTestSignedEnvelope(100, common.HexToHash("0x1234"), 1).EncodeSSZ(nil)
	require.NoError(t, err)

	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.StateVersion(255)} {
		_, err := service.DecodeGossipMessage("", encoded, version)
		require.ErrorContains(t, err, "unsupported execution payload envelope consensus version")
	}
	decoded, err := service.DecodeGossipMessage("", encoded, clparams.GloasVersion)
	require.NoError(t, err)
	require.NotNil(t, decoded)
}

func TestExecutionPayloadServiceDecodesTheEnvelopeLayoutOfTheFork(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	cfg := &clparams.MainnetBeaconConfig
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(cfg, clparams.HezeVersion)}
	envelope.Message.Payload.Extra = solid.NewExtraData()
	envelope.Message.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{0xc0}})
	envelope.Message.ExecutionRequests.ValidatorPQRegistrations.Append(&solid.ValidatorPQRegistrationRequest{})
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)

	decoded, err := service.DecodeGossipMessage("", encoded, clparams.HezeVersion)
	require.NoError(t, err)
	require.Equal(t, 1, decoded.Message.ExecutionRequests.ValidatorPQRegistrations.Len())

	_, err = service.DecodeGossipMessage("", encoded, clparams.GloasVersion)
	require.Error(t, err)
}

func TestExecutionPayloadServiceRejectsMalformedEnvelopeBeforePendingHash(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	envelope := newTestSignedEnvelope(100, common.HexToHash("0x1234"), 1)
	envelope.Message.Payload.Withdrawals.Append(nil)

	require.NotPanics(t, func() {
		err := service.ProcessMessage(context.Background(), nil, envelope)
		require.ErrorContains(t, err, "nil withdrawal at index 0")
	})
}

func TestExecutionPayloadServiceNilEnvelope(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)

	// Test nil envelope
	err := service.ProcessMessage(context.Background(), nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil execution payload envelope")

	// Test envelope with nil message
	err = service.ProcessMessage(context.Background(), nil, &cltypes.SignedExecutionPayloadEnvelope{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil execution payload envelope")
}

func TestExecutionPayloadServiceBlockNotFound(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	// Block not in forkchoice - should queue and return ErrIgnore
	err := service.ProcessMessage(context.Background(), nil, envelope)
	require.ErrorIs(t, err, ErrIgnore)

	// Verify envelope was queued (check internal state)
	impl := service.(*executionPayloadService)
	require.Equal(t, int32(1), impl.pending.count.Load())
	fcu.DeleteEnvelope(blockRoot)

	// Now add block to forkchoice
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)

	// Process same envelope again - should succeed now (block found)
	// Note: OnExecutionPayload mock returns nil by default
	err = service.ProcessMessage(context.Background(), nil, envelope)
	require.NoError(t, err)
}

func TestPendingEnvelopeHoldsPayloadPreparationUntilRemoved(t *testing.T) {
	service, store := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	_, finish, ok := store.TryBeginPayloadPreparation(t.Context(), 100, 101)
	require.True(t, ok)
	finish()

	store.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	_, _, ok = store.TryBeginPayloadPreparation(t.Context(), 100, 101)
	require.False(t, ok)

	envelopeHash, err := envelope.HashSSZ()
	require.NoError(t, err)
	key := pendingEnvelopeKey{blockRoot: blockRoot, envelopeHash: envelopeHash}
	jobValue, loaded := impl.pending.jobs.Load(key)
	require.True(t, loaded)
	jobValue.(*pendingJob[*pendingEnvelopeJob]).creationTime = time.Now().Add(-pendingEnvelopeExpiry - time.Second)
	impl.pending.processPending(t.Context())

	_, finish, ok = store.TryBeginPayloadPreparation(t.Context(), 100, 101)
	require.True(t, ok)
	finish()
}

func TestExecutionPayloadServiceDoesNotReportQueuedWhenPendingQueueFull(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	impl.pending.capacity = 1

	queuedRoot := common.HexToHash("0x1111")
	queued, err := impl.queuePendingEnvelope(queuedRoot, newTestSignedEnvelope(100, queuedRoot, 1), time.Now())
	require.NoError(t, err)
	require.True(t, queued)
	require.Equal(t, int32(1), impl.pending.count.Load())
	ownedBytes := impl.pendingBytes.Load()

	blockRoot := common.HexToHash("0x2222")
	output := captureServiceLogs(t)
	err = service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 2))

	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "pending job queue full")
	require.NotContains(t, output.String(), "Queued execution payload envelope for later processing")
	require.Equal(t, int32(1), impl.pending.count.Load())
	require.Equal(t, ownedBytes, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceIgnoresFutureSlotEnvelopeForUnknownBlock(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(1_000_000+1000, common.Hash{1}, 1))

	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "future slot")
	require.Equal(t, int32(0), impl.pending.count.Load())
	require.Equal(t, uint64(0), impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceQueuesCurrentSlotEnvelopeForUnknownBlock(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(1_000_000, common.Hash{1}, 1))

	require.ErrorIs(t, err, ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
}

func TestExecutionPayloadServicePreservesIngressTimeWhileWaitingForBlock(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, beaconevents.NewEventEmitter(), nil)
	service.(*executionPayloadService).pending.stopAndWait()
	impl := service.(*executionPayloadService)
	early := time.Unix(1_700_000_000, 250_000_000)
	late := early.Add(10 * time.Second)
	impl.now = func() time.Time { return early }
	blockRoot := common.Hash{1}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	receivedAt := make(chan time.Time, 1)
	forkchoiceMock.OnExecutionPayloadAtFn = func(_ context.Context, got *cltypes.SignedExecutionPayloadEnvelope, checkData, validate bool, received time.Time) error {
		require.Same(t, envelope, got)
		require.True(t, checkData)
		require.True(t, validate)
		receivedAt <- received
		return nil
	}
	impl.now = func() time.Time { return late }
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	impl.pending.processPending(t.Context())

	require.Equal(t, early, <-receivedAt)
}

func TestExecutionPayloadServiceIgnoresMalformedEnvelopeForUnknownBlockWithoutQueueing(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	envelope := newTestSignedEnvelope(100, common.HexToHash("0x1234"), 1)
	envelope.Message.Payload.Withdrawals = nil

	err := service.ProcessMessage(t.Context(), nil, envelope)
	require.ErrorIs(t, err, ErrIgnore)
	impl := service.(*executionPayloadService)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceRejectsMalformedEnvelopeForKnownBlock(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	envelope.Message.Payload.Withdrawals = nil

	err := service.ProcessMessage(t.Context(), nil, envelope)
	require.ErrorContains(t, err, "missing payload withdrawals")
	require.NotErrorIs(t, err, ErrIgnore)
}

func TestExecutionPayloadServiceRejectsMismatchedBuilderBeforePersistedEnvelopeRead(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	persisted := newTestSignedEnvelope(100, blockRoot, 1)
	fcu.SetEnvelope(blockRoot, persisted)
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return persisted, nil
	}

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 2))

	require.ErrorContains(t, err, "does not match bid builder index")
	require.NotErrorIs(t, err, ErrIgnore)
	require.Zero(t, reads.Load())
	require.False(t, fcu.OnExecutionPayloadCalled)
	require.False(t, service.(*executionPayloadService).seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 2}))
}

func TestExecutionPayloadServiceEmitsGossipEvent(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.Hash{1}
	stateRoot := common.Hash{2}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7, stateRoot)
	var stateCopies atomic.Int32
	forkchoiceMock.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		stateCopies.Add(1)
		return nil, errors.New("unexpected state copy")
	}
	forkchoiceMock.HeadVal = blockRoot
	forkchoiceMock.HeadSlotVal = 100
	envelope := newTestSignedEnvelope(100, blockRoot, 7)
	require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))

	require.Equal(t, beaconevents.OpExecutionPayloadGossip, receiveWithTimeout(t, events, "gossip event was not emitted").Event)
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
	require.Zero(t, stateCopies.Load())
}

func TestExecutionPayloadServiceAcceptsGossipWhenValidatedEnvelopeWaitsForColumns(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.Hash{1}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	forkchoiceMock.OnExecutionPayloadErr = forkchoice.ErrEIP7594ColumnDataNotAvailable
	envelope := newTestSignedEnvelope(100, blockRoot, 7)

	require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
	select {
	case event := <-events:
		require.Equal(t, beaconevents.OpExecutionPayloadGossip, event.Event)
		require.Equal(t, blockRoot, event.Data.(*beaconevents.ExecutionPayloadGossipData).BlockRoot)
	default:
		t.Fatal("validated gossip envelope did not emit execution_payload_gossip while waiting for columns")
	}
	held, ok := forkchoiceMock.GetGossipEnvelope(blockRoot)
	require.True(t, ok)
	require.Same(t, envelope, held)
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
}

func TestExecutionPayloadServiceHoldsEnvelopeOnlyWithMatchingBlobHashes(t *testing.T) {
	blockRoot := common.Hash{1}
	block := newTestGloasBlock(100, 7)
	bid := block.Block.Body.SignedExecutionPayloadBid.Message
	bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	for _, tc := range []struct {
		name       string
		blobHashes []common.Hash
		held       bool
	}{
		{name: "matching hashes", blobHashes: bid.VersionedHashes(), held: true},
		{name: "different hashes", blobHashes: []common.Hash{{2}}},
		{name: "no blob transaction"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			fcu.Blocks[blockRoot] = block
			envelope := newTestSignedEnvelope(100, blockRoot, 7)
			if tc.blobHashes != nil {
				raw, err := types.MarshalTransactionsBinary(types.Transactions{&types.BlobTx{
					DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}},
					BlobVersionedHashes:   tc.blobHashes,
				}})
				require.NoError(t, err)
				envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
			}

			impl := service.(*executionPayloadService)
			deadline := time.Now().Add(time.Hour)
			_, err := impl.queuePendingEnvelope(blockRoot, envelope, time.Now())
			require.NoError(t, err)
			require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
			require.Equal(t, tc.held, fcu.ExecutionPayloadReceivedBefore(blockRoot, deadline))

			_, held := fcu.GetGossipEnvelope(blockRoot)
			require.Equal(t, tc.held, held)
			requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 7)
		})
	}
}

func TestExecutionPayloadServiceNotifiesArrivalOfValidatedEnvelope(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()

	blockRoot := common.Hash{1}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	forkchoiceMock.OnExecutionPayloadErr = forkchoice.ErrEIP7594ColumnDataNotAvailable

	require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 7)))
	select {
	case root := <-emitter.EnvelopeArrived():
		require.Equal(t, blockRoot, root)
	default:
		t.Fatal("validated gossip envelope did not notify its arrival")
	}
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
}

func TestExecutionPayloadServiceNotifiesArrivalOfPendingEnvelopeOnceItsBlockIsKnown(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()

	blockRoot := common.Hash{1}
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 7)), ErrIgnore)
	require.Empty(t, emitter.EnvelopeArrived())

	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	impl.pending.processPending(t.Context())

	select {
	case root := <-emitter.EnvelopeArrived():
		require.Equal(t, blockRoot, root)
	default:
		t.Fatal("validated pending envelope did not notify its arrival")
	}
}

func TestExecutionPayloadServiceDoesNotEmitStaleHeadV2AfterReorg(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	stateEvents := make(chan *beaconevents.EventStream, 1)
	stateSubscription := emitter.State().Subscribe(stateEvents)
	defer stateSubscription.Unsubscribe()

	blockRoot := common.Hash{1}
	reorgRoot := common.Hash{9}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7, common.Hash{2})
	headState := state.New(cfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(100))
	require.NoError(t, headState.SetBlockRootAt(63, common.Hash{3}))
	require.NoError(t, headState.SetBlockRootAt(95, common.Hash{4}))
	forkchoiceMock.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state.CachingBeaconState) error) error {
		err := fn(headState)
		forkchoiceMock.HeadVal = reorgRoot
		return err
	}
	forkchoiceMock.HeadVal = blockRoot
	forkchoiceMock.HeadSlotVal = 100

	require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 7)))
	select {
	case event := <-stateEvents:
		t.Fatalf("emitted stale event after reorg: %#v", event)
	default:
	}
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
}

func TestExecutionPayloadServiceDoesNotEmitFullHeadV2AfterStatusChanges(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	stateEvents := make(chan *beaconevents.EventStream, 1)
	stateSubscription := emitter.State().Subscribe(stateEvents)
	defer stateSubscription.Unsubscribe()

	blockRoot := common.Hash{1}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7, common.Hash{2})
	headState := state.New(cfg)
	headState.SetVersion(clparams.GloasVersion)
	require.NoError(t, headState.SetSlot(100))
	require.NoError(t, headState.SetBlockRootAt(63, common.Hash{3}))
	require.NoError(t, headState.SetBlockRootAt(95, common.Hash{4}))
	forkchoiceMock.ViewStateAtBlockRootFn = func(_ common.Hash, fn func(*state.CachingBeaconState) error) error {
		err := fn(headState)
		forkchoiceMock.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
		return err
	}
	forkchoiceMock.HeadVal = blockRoot
	forkchoiceMock.HeadSlotVal = 100
	forkchoiceMock.HeadPayloadStatusVal = cltypes.PayloadStatusFull

	require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 7)))
	select {
	case event := <-stateEvents:
		t.Fatalf("emitted full head event after status changed: %#v", event)
	default:
	}
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
}

func TestExecutionPayloadServiceDoesNotEmitGossipWhenValidationFails(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.Hash{1}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	forkchoiceMock.ValidateExecutionPayloadEnvelopeForGossipErr = errors.New("invalid envelope signature")

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 7))
	require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
	require.False(t, forkchoiceMock.OnExecutionPayloadCalled)
	select {
	case event := <-events:
		t.Fatalf("emitted gossip event for invalid envelope: %#v", event)
	default:
	}
	require.Empty(t, emitter.EnvelopeArrived())
}

func TestExecutionPayloadServiceProgressesWhileEventFeedIsBlocked(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	slow := make(chan *beaconevents.EventStream)
	slowSubscription := emitter.Operation().Subscribe(slow)
	defer slowSubscription.Unsubscribe()
	ready := make(chan *beaconevents.EventStream)
	readySubscription := emitter.Operation().Subscribe(ready)
	defer readySubscription.Unsubscribe()
	blockedSendDone := make(chan struct{})
	go func() {
		emitter.Operation().SendAttestation(&beaconevents.AttestationData{})
		close(blockedSendDone)
	}()
	receiveWithTimeout(t, ready, "event feed did not become ready")

	blockRoot := common.Hash{1}
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	processDone := make(chan error, 1)
	ctx := t.Context()
	go func() { processDone <- service.ProcessMessage(ctx, nil, newTestSignedEnvelope(100, blockRoot, 7)) }()
	select {
	case err := <-processDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("execution payload gossip processing blocked on the event feed")
	}

	slowSubscription.Unsubscribe()
	select {
	case <-blockedSendDone:
	case <-time.After(time.Second):
		t.Fatal("legacy event send remained blocked after unsubscribe")
	}
	requireEnvelopeImportKeptSeen(t, forkchoiceMock, blockRoot, 7)
}

func TestExecutionPayloadServiceAlreadySeen(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	// Add block to forkchoice
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)

	// First call should succeed
	err := service.ProcessMessage(context.Background(), nil, envelope)
	require.NoError(t, err)

	// Second call with same (blockRoot, builderIndex) should be ignored
	err = service.ProcessMessage(context.Background(), nil, envelope)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "already seen envelope")
	requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
}

func TestExecutionPayloadServiceSharesSeenEnvelopeAdmissionWithREST(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	token, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(t.Context(), blockRoot, 1)
	require.NoError(t, err)
	fcu.FinishExecutionPayloadEnvelopeForGossip(token, true)

	err = service.ProcessMessage(context.Background(), nil, envelope)

	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "already seen")
	require.False(t, fcu.OnExecutionPayloadCalled)
}

func TestExecutionPayloadServiceRollsBackOnlyLookupRequiredAlreadySeen(t *testing.T) {
	for _, tc := range []struct {
		name          string
		claimError    error
		persisted     bool
		forgotten     bool
		expectedReads int32
	}{
		{name: "plain", claimError: forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen},
		{name: "plain after earlier receipt", claimError: forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen, persisted: true},
		{name: "lookup unavailable", claimError: forkchoice.ErrExecutionPayloadEnvelopeLookupRequired, forgotten: true, expectedReads: 1},
		{name: "lookup persisted", claimError: forkchoice.ErrExecutionPayloadEnvelopeLookupRequired, persisted: true, expectedReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			blockRoot := common.HexToHash("0x1234")
			envelope := newTestSignedEnvelope(100, blockRoot, 1)
			fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
			owner, err := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
			require.NoError(t, err)
			fcu.EnvelopeGossipAdmissions.Finish(owner, true)
			if tc.persisted {
				fcu.SetEnvelope(blockRoot, envelope)
				fcu.RecordExecutionPayloadArrival(blockRoot, 100, time.Unix(1, 0))
			}
			var reads atomic.Int32
			fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
				reads.Add(1)
				if tc.persisted {
					return envelope, nil
				}
				return nil, errors.New("persisted envelope unavailable")
			}
			fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
				return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, tc.claimError
			}

			err = service.ProcessMessage(t.Context(), nil, envelope)

			require.ErrorIs(t, err, ErrIgnore)
			require.Equal(t, tc.expectedReads, reads.Load())
			require.False(t, service.(*executionPayloadService).seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
			require.False(t, fcu.OnExecutionPayloadCalled)
			token, claimErr := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
			if tc.forgotten {
				require.NoError(t, claimErr)
				fcu.EnvelopeGossipAdmissions.Finish(token, false)
			} else {
				require.ErrorIs(t, claimErr, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
			}
		})
	}
}

func TestExecutionPayloadServiceQueuesSignedEnvelopeWhileAdmissionIsBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := setupExecutionPayloadService(t)
		tokens := make([]forkchoice.ExecutionPayloadEnvelopeAdmissionToken, 0, 1024)
		for i := range 1024 {
			token, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(t.Context(), common.Hash{byte(i), byte(i >> 8)}, uint64(i))
			require.NoError(t, err)
			tokens = append(tokens, token)
		}

		blockRoot := common.HexToHash("0xffff")
		envelope := newTestSignedEnvelope(100, blockRoot, 7)
		fcu.Blocks[blockRoot] = newTestGloasBlock(100, 7)
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
		impl := service.(*executionPayloadService)
		require.Equal(t, int32(1), impl.pending.count.Load())
		require.False(t, fcu.OnExecutionPayloadCalled)

		for _, token := range tokens {
			fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
		}
		require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))

		synctest.Wait()
		impl.pending.processPending(t.Context())
		require.Zero(t, impl.pending.count.Load())
		require.True(t, fcu.HasEnvelope(blockRoot))
		require.True(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 7}))
	})
}

func TestAdmissionBusyEnvelopeDoesNotHoldPayloadPreparation(t *testing.T) {
	service, store := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0xffff")
	envelope := newTestSignedEnvelope(100, blockRoot, 7)
	envelope.Signature[0] = 1
	store.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	store.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
	}
	ctx, finish, ok := store.TryBeginPayloadPreparation(t.Context(), 100, 101)
	require.True(t, ok)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	require.NoError(t, context.Cause(ctx))
	finish()
	require.Zero(t, service.(*executionPayloadService).pending.count.Load())
	_, finish, ok = store.TryBeginPayloadPreparation(t.Context(), 100, 101)
	require.True(t, ok)
	finish()
}

func TestExecutionPayloadServiceDropsPersistedPendingEnvelopeWhenAdmissionIsSaturated(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.HexToHash("0xffff")
	envelope := newTestSignedEnvelope(100, blockRoot, 7)
	duplicate := newTestSignedEnvelope(100, blockRoot, 7)
	duplicate.Message.Payload.GasUsed++
	signEnvelope(duplicate, testEnvelopeKey("builder", 7))

	deadline := time.Unix(1_700_000_000, 0)
	impl.now = func() time.Time { return deadline.Add(-time.Millisecond) }
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, duplicate), ErrIgnore)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	require.Equal(t, int32(2), impl.pending.count.Load())
	tokens := make([]forkchoice.ExecutionPayloadEnvelopeAdmissionToken, 0, 1024)
	for i := range 1024 {
		token, err := fcu.EnvelopeGossipAdmissions.TryClaim(common.Hash{byte(i), byte(i >> 8)}, uint64(i))
		require.NoError(t, err)
		tokens = append(tokens, token)
	}
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 7)
	fcu.SetEnvelope(blockRoot, envelope)
	fcu.RecordExecutionPayloadArrival(blockRoot, 100, deadline)
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return envelope, nil
	}

	impl.pending.processPending(t.Context())

	require.Zero(t, impl.pending.count.Load())
	require.True(t, fcu.ExecutionPayloadReceivedBefore(blockRoot, deadline))
	require.False(t, fcu.OnExecutionPayloadCalled)
	require.Positive(t, reads.Load())
	require.LessOrEqual(t, reads.Load(), int32(2))
	for _, token := range tokens {
		fcu.EnvelopeGossipAdmissions.Finish(token, false)
	}
	token, err := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 7)
	require.NoError(t, err)
	fcu.EnvelopeGossipAdmissions.Finish(token, false)
}

func TestExecutionPayloadServicePendingTryClaimRollsBackOnlyLookupRequiredAlreadySeen(t *testing.T) {
	for _, tc := range []struct {
		name              string
		claimError        error
		staleFirstCheck   bool
		persistedEnvelope bool
		wantKept          bool
		wantForgotten     bool
		wantReads         int32
		wantLocalSeen     bool
	}{
		{name: "lookup required from stale first check", staleFirstCheck: true, wantKept: true, wantForgotten: true, wantReads: 1},
		{name: "lookup required from persisted TOCTOU", wantKept: true, wantForgotten: true, wantReads: 1},
		{name: "plain", claimError: forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen},
		{
			name:              "lookup required with persisted envelope",
			claimError:        forkchoice.ErrExecutionPayloadEnvelopeLookupRequired,
			persistedEnvelope: true,
			wantReads:         1,
			wantLocalSeen:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				service, fcu := setupExecutionPayloadService(t)
				impl := service.(*executionPayloadService)
				blockRoot := common.HexToHash("0x1234")
				envelope := newTestSignedEnvelope(100, blockRoot, 1)
				require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
				require.Equal(t, int32(1), impl.pending.count.Load())
				fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
				var reads atomic.Int32
				fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
					reads.Add(1)
					if tc.persistedEnvelope {
						return envelope, nil
					}
					return nil, errors.New("unexpected persisted envelope read")
				}
				if tc.claimError == nil {
					if tc.staleFirstCheck {
						fcu.HasEnvelopeFunc = func(common.Hash) bool { return true }
					} else {
						var hasEnvelopeCalls atomic.Int32
						fcu.HasEnvelopeFunc = func(common.Hash) bool { return hasEnvelopeCalls.Add(1) > 1 }
					}
				} else {
					owner, err := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
					require.NoError(t, err)
					fcu.EnvelopeGossipAdmissions.Finish(owner, true)
					fcu.TryClaimExecutionPayloadEnvelopeForGossipFunc = func(common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
						return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, tc.claimError
					}
				}

				impl.pending.processPending(t.Context())

				if tc.wantKept {
					require.Equal(t, int32(1), impl.pending.count.Load())
					owner, err := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
					require.NoError(t, err)
					fcu.EnvelopeGossipAdmissions.Finish(owner, true)
					impl.pending.processPending(t.Context())
					require.Equal(t, tc.wantReads, reads.Load())
					_, err = fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
					require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
					fcu.ForgetExecutionPayloadEnvelopeForGossip(blockRoot, 1)
				} else {
					require.Zero(t, impl.pending.count.Load())
				}
				require.False(t, fcu.OnExecutionPayloadCalled)
				require.Equal(t, tc.wantReads, reads.Load())
				require.Equal(t, tc.wantLocalSeen, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
				fcu.HasEnvelopeFunc = func(common.Hash) bool { return false }
				token, claimErr := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
				if tc.wantForgotten || tc.wantKept {
					require.NoError(t, claimErr)
					fcu.EnvelopeGossipAdmissions.Finish(token, false)
				} else {
					require.ErrorIs(t, claimErr, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
				}
				if tc.wantKept {
					impl.pending.processPending(t.Context())
					require.Zero(t, impl.pending.count.Load())
					synctest.Wait()
					_, claimErr := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
					require.ErrorIs(t, claimErr, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
					require.True(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
				}
			})
		})
	}
}

func TestExecutionPayloadServicePacesPendingLookupPerIdentity(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.HexToHash("0x1234")
	first := newTestSignedEnvelope(100, blockRoot, 1)
	second := newTestSignedEnvelope(100, blockRoot, 1)
	second.Message.Payload.GasUsed++
	signEnvelope(second, testEnvelopeKey("builder", 1))
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, first), ErrIgnore)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, second), ErrIgnore)
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	fcu.HasEnvelopeFunc = func(common.Hash) bool { return true }
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return nil, errors.New("persisted envelope unavailable")
	}

	impl.pending.processPending(t.Context())
	require.Equal(t, int32(2), impl.pending.count.Load())
	require.Equal(t, int32(1), reads.Load())
	impl.pending.processPending(t.Context())
	require.Equal(t, int32(1), reads.Load())
}

func TestExecutionPayloadServiceLookupOwnerExpiryPreservesSiblingPacing(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.HexToHash("0x1234")
	older := newTestSignedEnvelope(100, blockRoot, 1)
	younger := newTestSignedEnvelope(100, blockRoot, 1)
	younger.Signature[0] = 1
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	fcu.HasEnvelopeFunc = func(common.Hash) bool { return true }
	var reads atomic.Int32
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		reads.Add(1)
		return nil, errors.New("persisted envelope unavailable")
	}
	olderHash, err := older.HashSSZ()
	require.NoError(t, err)
	olderJob := &pendingEnvelopeJob{envelope: older, finishPendingEnvelope: func() {}}
	require.Equal(t, pendingJobKeep, impl.tryProcessPendingEnvelope(t.Context(), pendingEnvelopeKey{blockRoot, olderHash}, olderJob))
	require.Equal(t, int32(1), reads.Load())

	youngerHash, err := younger.HashSSZ()
	require.NoError(t, err)
	youngerJob := &pendingEnvelopeJob{envelope: younger, finishPendingEnvelope: func() {}}
	storePendingJob(t, impl.pending, pendingEnvelopeKey{blockRoot, youngerHash}, youngerJob, time.Now())
	impl.pending.onExpired(pendingEnvelopeKey{blockRoot, olderHash}, olderJob)
	require.Equal(t, pendingJobKeep, impl.tryProcessPendingEnvelope(t.Context(), pendingEnvelopeKey{blockRoot, youngerHash}, youngerJob))
	require.Equal(t, int32(1), reads.Load())
}

func TestExecutionPayloadServicePendingBusyIdentityDoesNotBlockOtherJobs(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	rootA := common.Hash{1}
	rootB := common.Hash{2}
	envelopeA := newTestSignedEnvelope(100, rootA, 1)
	envelopeB := newTestSignedEnvelope(100, rootB, 2)
	fcu.Blocks[rootA] = newTestGloasBlock(100, 1)
	fcu.Blocks[rootB] = newTestGloasBlock(100, 2)
	owner, err := fcu.EnvelopeGossipAdmissions.Claim(t.Context(), rootA, 1)
	require.NoError(t, err)
	defer fcu.EnvelopeGossipAdmissions.Finish(owner, false)
	fcu.TryClaimExecutionPayloadEnvelopeForGossipFunc = func(root common.Hash, builderIndex uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
		return fcu.EnvelopeGossipAdmissions.TryClaim(root, builderIndex)
	}
	queued, err := impl.queuePendingEnvelope(rootA, envelopeA, time.Now())
	require.NoError(t, err)
	require.True(t, queued)
	queued, err = impl.queuePendingEnvelope(rootB, envelopeB, time.Now())
	require.NoError(t, err)
	require.True(t, queued)
	processed := make(chan common.Hash, 2)
	fcu.OnExecutionPayloadFn = func(_ context.Context, envelope *cltypes.SignedExecutionPayloadEnvelope, _, _ bool) error {
		processed <- envelope.Message.BeaconBlockRoot
		return nil
	}

	impl.pending.processPending(t.Context())

	require.Equal(t, rootB, receiveWithTimeout(t, processed, "second pending envelope was not processed"))
	require.Equal(t, int32(1), impl.pending.count.Load())
	hashA, err := envelopeA.HashSSZ()
	require.NoError(t, err)
	_, queuedA := impl.pending.jobs.Load(pendingEnvelopeKey{blockRoot: rootA, envelopeHash: hashA})
	require.True(t, queuedA)

	fcu.EnvelopeGossipAdmissions.Finish(owner, false)
	impl.pending.processPending(t.Context())
	require.Equal(t, rootA, receiveWithTimeout(t, processed, "first pending envelope was not processed"))
	require.Zero(t, impl.pending.count.Load())
}

func TestExecutionPayloadServicePendingRejectsBuilderMismatchBeforeAdmission(t *testing.T) {
	for _, tc := range []struct {
		name  string
		block func() *cltypes.SignedBeaconBlock
	}{
		{name: "builder mismatch", block: func() *cltypes.SignedBeaconBlock { return newTestGloasBlock(100, 2) }},
		{name: "missing bid", block: func() *cltypes.SignedBeaconBlock {
			block := newTestGloasBlock(100, 1)
			block.Block.Body.SignedExecutionPayloadBid = nil
			return block
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			blockRoot := common.HexToHash("0x1234")
			envelope := newTestSignedEnvelope(100, blockRoot, 1)

			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
			require.Equal(t, int32(1), impl.pending.count.Load())
			fcu.Blocks[blockRoot] = tc.block()
			var tryClaims atomic.Int32
			fcu.TryClaimExecutionPayloadEnvelopeForGossipFunc = func(root common.Hash, builderIndex uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
				tryClaims.Add(1)
				return fcu.EnvelopeGossipAdmissions.TryClaim(root, builderIndex)
			}

			impl.pending.processPending(t.Context())

			require.Zero(t, impl.pending.count.Load())
			require.Zero(t, tryClaims.Load())
			require.False(t, fcu.OnExecutionPayloadCalled)
			require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
			token, err := fcu.EnvelopeGossipAdmissions.TryClaim(blockRoot, 1)
			require.NoError(t, err)
			fcu.EnvelopeGossipAdmissions.Finish(token, false)
		})
	}
}

func TestExecutionPayloadServiceIgnoresSeenEnvelopeWhenPersistenceIsUnavailable(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	service.(*executionPayloadService).seenEnvelopesCache.Add(seenEnvelopeKey{blockRoot, 1}, struct{}{})

	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, envelope), ErrIgnore)
}

func TestExecutionPayloadServiceSlotBelowFinalized(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(50, blockRoot, 1) // slot 50

	// Add block to forkchoice
	fcu.Blocks[blockRoot] = newTestGloasBlock(51, 1)

	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2}

	err := service.ProcessMessage(context.Background(), nil, envelope)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "envelope slot 50 < finalized slot 64")
}

func TestExecutionPayloadServiceRejectsFinalizedUnknownBlockBeforeQueue(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2}
	envelope := newTestSignedEnvelope(63, common.HexToHash("0x1234"), 1)

	err := service.ProcessMessage(context.Background(), nil, envelope)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "envelope slot 63 < finalized slot 64")
	impl := service.(*executionPayloadService)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceUsesFinalizedEpochStartBoundary(t *testing.T) {
	for _, tc := range []struct {
		name string
		slot uint64
	}{
		{name: "exact", slot: 64},
		{name: "above", slot: 65},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			root := common.Hash{byte(tc.slot)}
			fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 2}
			fcu.FinalizedSlotVal = 95
			fcu.Blocks[root] = newTestGloasBlock(tc.slot, 1)

			err := service.ProcessMessage(context.Background(), nil, newTestSignedEnvelope(tc.slot, root, 1))
			require.NoError(t, err)
			requireEnvelopeImportKeptSeen(t, fcu, root, 1)
		})
	}
}

func TestExecutionPayloadServiceImportDoesNotChangeAcceptedGossipVerdict(t *testing.T) {
	for _, tc := range []struct {
		name       string
		processErr error
	}{
		{name: "success"},
		{name: "indices pending", processErr: forkchoice.ErrExecutionPayloadEnvelopeIndicesPending},
		{name: "persistence failed", processErr: forkchoice.ErrExecutionPayloadEnvelopePersistenceFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			events := make(chan *beaconevents.EventStream, 1)
			subscription := impl.emitters.Operation().Subscribe(events)
			defer subscription.Unsubscribe()
			blockRoot := common.HexToHash("0x1234")
			envelope := newTestSignedEnvelope(100, blockRoot, 1)
			fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
			fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3}
			imported := make(chan struct{})
			fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
				fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 4}
				close(imported)
				return tc.processErr
			}

			err := service.ProcessMessage(context.Background(), nil, envelope)

			require.NoError(t, err)
			receiveWithTimeout(t, imported, "payload import did not run")
			seenKey := seenEnvelopeKey{beaconBlockRoot: blockRoot, builderIndex: 1}
			if tc.processErr == nil {
				requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
				require.True(t, impl.seenEnvelopesCache.Contains(seenKey))
			} else {
				requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
				require.False(t, impl.seenEnvelopesCache.Contains(seenKey))
			}
			select {
			case event := <-events:
				require.Equal(t, beaconevents.OpExecutionPayloadGossip, event.Event)
			default:
				t.Fatal("accepted gossip envelope did not emit an event")
			}
		})
	}
}

func TestExecutionPayloadServiceSuccess(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	envelope.Message.Payload.BlockHash = common.HexToHash("0xb10c")

	// Add block to forkchoice
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	fcu.FinalizedSlotVal = 50

	// Process should succeed
	err := service.ProcessMessage(context.Background(), nil, envelope)
	require.NoError(t, err)

	// Verify envelope was marked as seen
	impl := service.(*executionPayloadService)
	seenKey := seenEnvelopeKey{
		beaconBlockRoot: blockRoot,
		builderIndex:    1,
	}
	require.True(t, impl.seenEnvelopesCache.Contains(seenKey))
	requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
}

func TestExecutionPayloadServiceAcceptsAndRollsBackSeenWhenImportIsCanceled(t *testing.T) {
	for _, processErr := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(processErr.Error(), func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			blockRoot := common.HexToHash("0x1234")
			fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
			fcu.FinalizedSlotVal = 50
			imported := make(chan struct{})
			fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
				close(imported)
				return processErr
			}

			err := service.ProcessMessage(context.Background(), nil, newTestSignedEnvelope(100, blockRoot, 1))
			require.NoError(t, err)
			receiveWithTimeout(t, imported, "payload import did not run")
			requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
			require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
		})
	}
}

func TestExecutionPayloadServiceAcceptsAndRollsBackSeenWhenImportFailsLocally(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	imported := make(chan struct{})
	fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
		close(imported)
		return errors.New("engine unavailable")
	}

	err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 1))

	require.NoError(t, err)
	receiveWithTimeout(t, imported, "payload import did not run")
	requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
	require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
}

func TestExecutionPayloadServiceAcceptsEnvelopeWhenImportRejectsPayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "EL invalid", err: fmt.Errorf("%w: execution payload is invalid", forkchoice.ErrInvalidExecutionPayloadEnvelope)},
		{name: "invalid signature", err: fmt.Errorf("%w: invalid envelope signature", forkchoice.ErrInvalidExecutionPayloadEnvelope)},
		{name: "commitment mismatch", err: fmt.Errorf("%w: prev_randao does not match bid", forkchoice.ErrInvalidExecutionPayloadEnvelope)},
		{name: "state transition failure", err: fmt.Errorf("%w: state transition failed", forkchoice.ErrInvalidExecutionPayloadEnvelope)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			blockRoot := common.HexToHash("0x1234")
			fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
			imported := make(chan struct{})
			fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
				close(imported)
				return tc.err
			}
			envelope := newTestSignedEnvelope(100, blockRoot, 1)

			require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
			receiveWithTimeout(t, imported, "payload import did not run")
			requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
		})
	}
}

func TestExecutionPayloadServiceReturnsGossipVerdictBeforeImportFinishes(t *testing.T) {
	serviceCtx, cancelService := context.WithCancel(t.Context())
	defer cancelService()
	fcu := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(serviceCtx, newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, emitter, nil)
	receivedAt := time.Unix(1_700_000_000, 250_000_000)
	service.(*executionPayloadService).now = func() time.Time { return receivedAt }
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	importStarted := make(chan context.Context, 1)
	releaseImport := make(chan struct{})
	importDone := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseImport) }) })
	fcu.OnExecutionPayloadAtFn = func(ctx context.Context, _ *cltypes.SignedExecutionPayloadEnvelope, _, _ bool, _ time.Time) error {
		importStarted <- ctx
		<-releaseImport
		close(importDone)
		return nil
	}
	gossipCtx, cancelGossip := context.WithCancel(t.Context())
	verdict := make(chan error, 1)
	go func() {
		verdict <- service.ProcessMessage(gossipCtx, nil, newTestSignedEnvelope(100, blockRoot, 1))
	}()

	var importCtx context.Context
	select {
	case importCtx = <-importStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("payload import did not start")
	}
	deadline, bounded := importCtx.Deadline()
	require.True(t, bounded)
	require.WithinDuration(t, time.Now().Add(executionPayloadImportTimeout), deadline, time.Second)
	select {
	case err := <-verdict:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("gossip verdict waited for payload import")
	}
	require.True(t, fcu.ExecutionPayloadReceivedBefore(blockRoot, receivedAt.Add(time.Nanosecond)))
	select {
	case event := <-events:
		require.Equal(t, beaconevents.OpExecutionPayloadGossip, event.Event)
	default:
		t.Fatal("gossip event was not emitted before payload import finished")
	}
	cancelGossip()
	require.NoError(t, importCtx.Err())
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelWait()
	_, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(waitCtx, blockRoot, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	releaseOnce.Do(func() { close(releaseImport) })
	select {
	case <-importDone:
	case <-time.After(5 * time.Second):
		t.Fatal("payload import did not finish")
	}
	requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
}

func TestExecutionPayloadServiceRejectsEnvelopeThatFailsGossipValidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		validation error
		wantIgnore bool
	}{
		{name: "reject", validation: errors.New("signature does not match block")},
		{name: "ignore", validation: fmt.Errorf("%w: state unavailable", forkchoice.ErrIgnore), wantIgnore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			fcu := mock_services.NewForkChoiceStorageMock(t)
			emitter := beaconevents.NewEventEmitter()
			service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
			service.(*executionPayloadService).pending.stopAndWait()
			events := make(chan *beaconevents.EventStream, 1)
			subscription := emitter.Operation().Subscribe(events)
			defer subscription.Unsubscribe()
			blockRoot := common.HexToHash("0x1234")
			fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
			fcu.ValidateExecutionPayloadEnvelopeForGossipErr = tc.validation
			var imports atomic.Int32
			fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
				imports.Add(1)
				return nil
			}

			err := service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 1))

			if tc.wantIgnore {
				require.ErrorIs(t, err, ErrIgnore)
			} else {
				require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
				require.NotErrorIs(t, err, ErrIgnore)
			}
			require.Zero(t, imports.Load())
			require.Empty(t, fcu.GossipEnvelopes)
			require.False(t, service.(*executionPayloadService).seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
			select {
			case event := <-events:
				t.Fatalf("rejected envelope emitted event %s", event.Event)
			default:
			}
		})
	}
}

func TestExecutionPayloadServiceParksEnvelopeOnlyWhenGossipStateIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		validation error
		parked     bool
	}{
		{name: "state unavailable", validation: forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable, parked: true},
		{name: "replay failed", validation: fmt.Errorf("%w: state replay failed", forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			root := common.Hash{1}
			builderIndex := uint64(1)
			envelope := newTestSignedEnvelope(100, root, builderIndex)
			fcu.Blocks[root] = newTestGloasBlock(100, builderIndex)
			fcu.ValidateExecutionPayloadEnvelopeForGossipErr = tc.validation
			var imports atomic.Int32
			fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
				imports.Add(1)
				return nil
			}

			err := service.ProcessMessage(t.Context(), nil, envelope)

			require.ErrorIs(t, err, ErrIgnore)
			require.Equal(t, tc.parked, fcu.HasPendingExecutionPayloadEnvelope(root))
			require.Zero(t, imports.Load())
			require.Empty(t, fcu.GossipEnvelopes)
			require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{root, builderIndex}))
			token, err := fcu.TryClaimExecutionPayloadEnvelopeForGossip(root, builderIndex)
			require.NoError(t, err)
			fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
		})
	}
}

func TestExecutionPayloadServiceRollsBackSeenAfterTransientImportFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := setupExecutionPayloadService(t)
		blockRoot := common.HexToHash("0x1234")
		fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		imports := make(chan int, 2)
		var calls atomic.Int32
		fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			call := int(calls.Add(1))
			imports <- call
			if call == 1 {
				return errors.New("engine temporarily unavailable")
			}
			return nil
		}
		envelope := newTestSignedEnvelope(100, blockRoot, 1)

		require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
		require.Equal(t, 1, receiveWithTimeout(t, imports, "first payload import did not run"))
		synctest.Wait() // the import's rollback must finish before the retry can claim the envelope
		require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
		require.Equal(t, 2, receiveWithTimeout(t, imports, "second payload import did not run"))
		requireEnvelopeImportKeptSeen(t, fcu, blockRoot, 1)
	})
}

func TestExecutionPayloadServiceHoldsPayloadPreparationUntilImportEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		serviceCtx, cancelService := context.WithCancel(t.Context())
		defer cancelService()
		fcu := mock_services.NewForkChoiceStorageMock(t)
		service := NewExecutionPayloadService(serviceCtx, newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), nil)
		blockRoot := common.HexToHash("0x1234")
		fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		started := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			close(started)
			<-release
			close(done)
			return nil
		}
		verdict := make(chan error, 1)
		go func() {
			verdict <- service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 1))
		}()
		receiveWithTimeout(t, started, "payload import did not start")
		select {
		case err := <-verdict:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("gossip verdict waited for payload import")
		}

		_, _, ok := fcu.TryBeginPayloadPreparation(t.Context(), 100, 100)
		require.False(t, ok)
		releaseOnce.Do(func() { close(release) })
		receiveWithTimeout(t, done, "payload import did not finish")
		synctest.Wait()
		_, finish, available := fcu.TryBeginPayloadPreparation(t.Context(), 100, 100)
		require.True(t, available)
		if available {
			finish()
		}
	})
}

func TestExecutionPayloadServiceReleasesOwnershipWhenGossipEmitPanics(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	root := common.Hash{1}
	builderIndex := uint64(1)
	fcu.Blocks[root] = newTestGloasBlock(100, builderIndex)
	impl.emitters = nil

	require.Panics(t, func() {
		_ = service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, root, builderIndex))
	})

	require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{root, builderIndex}))
	token, err := fcu.TryClaimExecutionPayloadEnvelopeForGossip(root, builderIndex)
	require.NoError(t, err)
	fcu.FinishExecutionPayloadEnvelopeForGossip(token, false)
	_, finish, ok := fcu.TryBeginPayloadPreparation(t.Context(), 100, 100)
	require.True(t, ok)
	finish()
	require.True(t, impl.backgroundImportBytes.TryAcquire(int64(maxBackgroundImportBytes)))
	impl.backgroundImportBytes.Release(int64(maxBackgroundImportBytes))
}

func TestExecutionPayloadServiceRecoversPanickingImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		output := captureServiceLogs(t)
		service, fcu := setupExecutionPayloadService(t)
		impl := service.(*executionPayloadService)
		blockRoot := common.HexToHash("0x1234")
		fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		importStarted := make(chan struct{})
		fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			close(importStarted)
			panic("payload import panic")
		}

		require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 1)))
		receiveWithTimeout(t, importStarted, "payload import did not start")
		requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
		require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
		synctest.Wait()
		_, finish, available := fcu.TryBeginPayloadPreparation(t.Context(), 100, 100)
		require.True(t, available)
		if available {
			finish()
		}
		require.Contains(t, output.String(), "Recovered from panicking execution payload envelope import")
		require.Contains(t, output.String(), "payload import panic")
	})
}

func TestExecutionPayloadServiceAcceptsValidatedEnvelopeWithIndicesPending(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	fcu := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	var calls atomic.Int32
	var validations atomic.Int32
	var persisted atomic.Bool
	imports := make(chan struct{}, 1)
	fcu.HasEnvelopeFunc = func(root common.Hash) bool {
		return root == blockRoot && persisted.Load()
	}
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		calls.Add(1)
		persisted.Store(true)
		imports <- struct{}{}
		return forkchoice.ErrExecutionPayloadEnvelopeIndicesPending
	}
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		validations.Add(1)
		return nil
	}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
	require.Equal(t, beaconevents.OpExecutionPayloadGossip, receiveWithTimeout(t, events, "gossip event was not emitted").Event)
	impl := service.(*executionPayloadService)
	seenKey := seenEnvelopeKey{blockRoot, 1}
	receiveWithTimeout(t, imports, "payload import did not run")
	waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := fcu.ClaimExecutionPayloadEnvelopeForGossip(waitCtx, blockRoot, 1)
	require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
	require.True(t, impl.seenEnvelopesCache.Contains(seenKey))
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	select {
	case <-imports:
		t.Fatal("already seen envelope was imported again")
	default:
	}
	select {
	case event := <-events:
		t.Fatalf("already seen envelope emitted event %s", event.Event)
	default:
	}
	require.Equal(t, int32(1), calls.Load())
	require.Equal(t, int32(1), validations.Load())
}

func TestExecutionPayloadServiceRejectsEnvelopeThatFailsValidationWithoutImporting(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	fcu := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
		t.Error("import ran")
		return nil
	}
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		return errors.New("forged signature")
	}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)

	err := service.ProcessMessage(t.Context(), nil, envelope)

	require.ErrorContains(t, err, "forged signature")
	require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
	require.NotErrorIs(t, err, ErrIgnore)
	impl := service.(*executionPayloadService)
	require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
	select {
	case event := <-events:
		t.Fatalf("unvalidated envelope emitted event %s", event.Event)
	default:
	}
	requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
}

func TestExecutionPayloadServiceDropsQueuedEnvelopeWhenFinalityPassesItsSlot(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	fcu := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3}

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())

	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	fcu.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 4}
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		t.Error("validation ran")
		return nil
	}
	fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
		t.Error("import ran")
		return nil
	}

	impl.pending.processPending(t.Context())

	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
	require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
	select {
	case event := <-events:
		t.Fatalf("finalized envelope emitted event %s", event.Event)
	default:
	}
	requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
}

func TestExecutionPayloadServiceAcceptsPersistenceFailureWithoutMarkingSeen(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	fcu := mock_services.NewForkChoiceStorageMock(t)
	emitter := beaconevents.NewEventEmitter()
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), fcu, newTestEnvelopeClock(1_000_000), cfg, emitter, nil)
	service.(*executionPayloadService).pending.stopAndWait()
	events := make(chan *beaconevents.EventStream, 2)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	blockRoot := common.HexToHash("0x1234")
	fcu.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	var calls atomic.Int32
	imports := make(chan struct{}, 2)
	fcu.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		calls.Add(1)
		imports <- struct{}{}
		return forkchoice.ErrExecutionPayloadEnvelopePersistenceFailed
	}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	impl := service.(*executionPayloadService)

	require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
	require.Equal(t, beaconevents.OpExecutionPayloadGossip, receiveWithTimeout(t, events, "first gossip event was not emitted").Event)
	receiveWithTimeout(t, imports, "first payload import did not run")
	seenKey := seenEnvelopeKey{blockRoot, 1}
	requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
	require.False(t, impl.seenEnvelopesCache.Contains(seenKey))
	require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
	require.Equal(t, beaconevents.OpExecutionPayloadGossip, receiveWithTimeout(t, events, "second gossip event was not emitted").Event)
	receiveWithTimeout(t, imports, "second payload import did not run")
	requireEnvelopeImportReleased(t, fcu, blockRoot, 1)
	require.False(t, impl.seenEnvelopesCache.Contains(seenKey))
	require.Equal(t, int32(2), calls.Load())
}

func TestExecutionPayloadServicePendingEnvelopeExpiry(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	ctx := t.Context()

	// Use a stopped queue so expiry is processed explicitly.
	impl := &executionPayloadService{
		ctx:             t.Context(),
		forkchoiceStore: forkchoiceMock,
		beaconCfg:       cfg,
		emitters:        beaconevents.NewEventEmitter(),
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()
	seenCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	require.NoError(t, err)
	impl.seenEnvelopesCache = seenCache

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	envelopeHash, err := envelope.HashSSZ()
	require.NoError(t, err)

	// Add expired job directly
	key := pendingEnvelopeKey{
		blockRoot:    blockRoot,
		envelopeHash: envelopeHash,
	}
	ownedBytes := uint64(envelope.EncodingSizeSSZ())
	storePendingJob(t, impl.pending, key, &pendingEnvelopeJob{envelope: envelope, ownedBytes: ownedBytes, finishPendingEnvelope: func() {}}, time.Now().Add(-(pendingEnvelopeExpiry + time.Second)))
	impl.pendingBytes.Store(ownedBytes)

	// Process pending - should remove expired
	impl.pending.processPending(ctx)

	require.Equal(t, int32(0), impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
	_, exists := impl.pending.jobs.Load(key)
	require.False(t, exists)
}

func TestExecutionPayloadServicePendingEnvelopeProcessing(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	ctx := t.Context()

	// Use a stopped queue so pending jobs are processed explicitly.
	impl := &executionPayloadService{
		ctx:                   t.Context(),
		forkchoiceStore:       forkchoiceMock,
		beaconCfg:             cfg,
		emitters:              beaconevents.NewEventEmitter(),
		backgroundImportBytes: semaphore.NewWeighted(int64(maxBackgroundImportBytes)),
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()
	seenCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	require.NoError(t, err)
	impl.seenEnvelopesCache = seenCache

	blockRoot := common.HexToHash("0x1234")
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	envelopeHash, err := envelope.HashSSZ()
	require.NoError(t, err)

	// Add pending job
	key := pendingEnvelopeKey{
		blockRoot:    blockRoot,
		envelopeHash: envelopeHash,
	}
	ownedBytes := uint64(envelope.EncodingSizeSSZ())
	storePendingJob(t, impl.pending, key, &pendingEnvelopeJob{envelope: envelope, ownedBytes: ownedBytes, finishPendingEnvelope: func() {}}, time.Now())
	impl.pendingBytes.Store(ownedBytes)

	// Block not yet available - should keep pending
	impl.pending.processPending(ctx)
	require.Equal(t, int32(1), impl.pending.count.Load())

	// Now add block
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)

	// Process again - should process and remove
	impl.pending.processPending(ctx)
	require.Equal(t, int32(0), impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
	_, exists := impl.pending.jobs.Load(key)
	require.False(t, exists)

	// Envelope should be marked as seen
	require.True(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
}

func TestExecutionPayloadServiceMultiplePendingForSameBlock(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	ctx := t.Context()

	impl := &executionPayloadService{
		ctx:                   t.Context(),
		forkchoiceStore:       forkchoiceMock,
		beaconCfg:             cfg,
		emitters:              beaconevents.NewEventEmitter(),
		backgroundImportBytes: semaphore.NewWeighted(int64(maxBackgroundImportBytes)),
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()
	seenCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	require.NoError(t, err)
	impl.seenEnvelopesCache = seenCache

	blockRoot := common.HexToHash("0x1234")

	// Create two different envelopes for the same block (different builders)
	envelope1 := newTestSignedEnvelope(100, blockRoot, 1)
	envelope2 := newTestSignedEnvelope(100, blockRoot, 2)

	hash1, _ := envelope1.HashSSZ()
	hash2, _ := envelope2.HashSSZ()

	// Add both as pending
	ownedBytes1 := uint64(envelope1.EncodingSizeSSZ())
	ownedBytes2 := uint64(envelope2.EncodingSizeSSZ())
	storePendingJob(t, impl.pending, pendingEnvelopeKey{blockRoot, hash1}, &pendingEnvelopeJob{envelope: envelope1, ownedBytes: ownedBytes1, finishPendingEnvelope: func() {}}, time.Now())
	storePendingJob(t, impl.pending, pendingEnvelopeKey{blockRoot, hash2}, &pendingEnvelopeJob{envelope: envelope2, ownedBytes: ownedBytes2, finishPendingEnvelope: func() {}}, time.Now())
	impl.pendingBytes.Store(ownedBytes1 + ownedBytes2)

	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)

	// Process - both should be processed
	impl.pending.processPending(ctx)

	require.Equal(t, int32(0), impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
	require.True(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 1}))
	require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{blockRoot, 2}))
}

func TestExecutionPayloadServicePendingQueueCap(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)

	seenCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	require.NoError(t, err)
	impl := &executionPayloadService{
		ctx:                t.Context(),
		forkchoiceStore:    forkchoiceMock,
		beaconCfg:          cfg,
		emitters:           beaconevents.NewEventEmitter(),
		seenEnvelopesCache: seenCache,
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()

	impl.pending.count.Store(maxPendingEnvelopes)

	blockRoot := common.HexToHash("0xffff")
	envelope := newTestSignedEnvelope(100, blockRoot, 999)

	queued, err := impl.queuePendingEnvelope(blockRoot, envelope, time.Now())
	require.ErrorIs(t, err, errPendingJobQueueFull)
	require.False(t, queued)

	require.Equal(t, int32(maxPendingEnvelopes), impl.pending.count.Load())
	envelopeHash, err := envelope.HashSSZ()
	require.NoError(t, err)
	_, exists := impl.pending.jobs.Load(pendingEnvelopeKey{blockRoot, envelopeHash})
	require.False(t, exists)
}

func TestExecutionPayloadServicePendingQueueCapConcurrent(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)

	seenCache, err := lru.New[seenEnvelopeKey, struct{}]("seen_envelopes", seenEnvelopeCacheSize)
	require.NoError(t, err)
	impl := &executionPayloadService{
		ctx:                t.Context(),
		forkchoiceStore:    forkchoiceMock,
		beaconCfg:          cfg,
		emitters:           beaconevents.NewEventEmitter(),
		seenEnvelopesCache: seenCache,
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()

	impl.pending.count.Store(maxPendingEnvelopes - 5)

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			blockRoot := common.Hash{byte(i), byte(i >> 8)}
			envelope := newTestSignedEnvelope(100, blockRoot, uint64(10000+i))
			_, _ = impl.queuePendingEnvelope(blockRoot, envelope, time.Now())
		})
	}
	wg.Wait()

	require.Equal(t, int32(maxPendingEnvelopes), impl.pending.count.Load())
	stored := 0
	impl.pending.jobs.Range(func(_, _ any) bool {
		stored++
		return true
	})
	require.Equal(t, 5, stored)
}

func TestExecutionPayloadServicePendingQueueOwnsBoundedBytes(t *testing.T) {
	service, forkchoiceMock := setupExecutionPayloadService(t)
	var forkchoiceAdmissions atomic.Int32
	forkchoiceMock.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		forkchoiceAdmissions.Add(1)
		return nil
	}

	largeTransaction := make([]byte, int(clparams.MaxPayloadSize)-1024)
	for i := range 7 {
		root := common.Hash{byte(i + 1)}
		envelope := newTestSignedEnvelope(100, root, uint64(i+1))
		envelope.Message.Payload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{largeTransaction})
		signEnvelope(envelope, testEnvelopeKey("builder", i+1))
		err := service.ProcessMessage(t.Context(), nil, envelope)
		require.ErrorIs(t, err, ErrIgnore)
		if i == 6 {
			require.ErrorContains(t, err, "capacity reached")
		}
	}

	impl := service.(*executionPayloadService)
	require.Equal(t, int32(6), impl.pending.count.Load())
	require.Zero(t, forkchoiceAdmissions.Load())
}

func TestExecutionPayloadServiceQueuesValidatedEnvelopeWhenBackgroundImportBytesAreExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &clparams.MainnetBeaconConfig
		fcu := mock_services.NewForkChoiceStorageMock(t)
		observer := &pendingHoldSeenObserver{
			ForkChoiceStorageMock: fcu,
			seenKey:               seenEnvelopeKey{common.Hash{5}, 5},
		}
		service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), observer, newTestEnvelopeClock(1_000_000), cfg, beaconevents.NewEventEmitter(), nil)
		impl := service.(*executionPayloadService)
		observer.service = impl
		impl.pending.stopAndWait()
		largeTransaction := make([]byte, int(clparams.MaxChunkSize)-1024)
		envelopes := make([]*cltypes.SignedExecutionPayloadEnvelope, 6)
		for i := range envelopes {
			slot := uint64(100)
			if i == 4 {
				slot = 200
			}
			root := common.Hash{byte(i + 1)}
			builderIndex := uint64(i + 1)
			fcu.Blocks[root] = newTestGloasBlock(slot, builderIndex)
			envelopes[i] = newTestSignedEnvelope(slot, root, builderIndex)
			envelopes[i].Message.Payload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{largeTransaction})
		}

		importsStarted := make(chan struct{}, len(envelopes))
		release := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		var imports atomic.Int32
		fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			imports.Add(1)
			importsStarted <- struct{}{}
			<-release
			return nil
		}

		for _, envelope := range envelopes[:4] {
			require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
		}
		for range 4 {
			receiveWithTimeout(t, importsStarted, "payload import did not start")
		}

		fifth := envelopes[4]
		err := service.ProcessMessage(t.Context(), nil, fifth)
		require.ErrorIs(t, err, ErrIgnore)
		require.Equal(t, int32(1), impl.pending.count.Load())
		require.Equal(t, uint64(fifth.EncodingSizeSSZ()), impl.pendingBytes.Load())
		require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{fifth.Message.BeaconBlockRoot, fifth.Message.BuilderIndex}))
		requireEnvelopeImportReleased(t, fcu, fifth.Message.BeaconBlockRoot, fifth.Message.BuilderIndex)
		_, _, ok := fcu.TryBeginPayloadPreparation(t.Context(), 200, 201)
		require.False(t, ok)

		releaseOnce.Do(func() { close(release) })
		synctest.Wait()
		_, finish, available := fcu.TryBeginPayloadPreparation(t.Context(), 100, 101)
		require.True(t, available)
		if available {
			finish()
		}
		require.NoError(t, service.ProcessMessage(t.Context(), nil, envelopes[5]))
		receiveWithTimeout(t, importsStarted, "sixth payload import did not start")

		impl.pending.processPending(t.Context())
		receiveWithTimeout(t, importsStarted, "pending payload import did not start")
		require.Zero(t, impl.pending.count.Load())
		require.Zero(t, impl.pendingBytes.Load())
		require.True(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{fifth.Message.BeaconBlockRoot, fifth.Message.BuilderIndex}))
		_, finish, ok = fcu.TryBeginPayloadPreparation(t.Context(), 200, 201)
		require.True(t, ok)
		finish()
		require.Equal(t, int32(6), imports.Load())
		require.NotContains(t, observer.seenAtBegins, true)
	})
}

func TestExecutionPayloadServiceIgnoresEnvelopeWhenBackgroundImportBytesAreExhaustedAndPendingQueueRefuses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		occupy func(t *testing.T, impl *executionPayloadService, envelope *cltypes.SignedExecutionPayloadEnvelope)
	}{
		{name: "pending bytes full", occupy: func(_ *testing.T, impl *executionPayloadService, _ *cltypes.SignedExecutionPayloadEnvelope) {
			impl.pendingBytes.Store(maxPendingEnvelopeBytes)
		}},
		{name: "already pending", occupy: func(t *testing.T, impl *executionPayloadService, envelope *cltypes.SignedExecutionPayloadEnvelope) {
			queued, err := impl.queuePendingEnvelope(envelope.Message.BeaconBlockRoot, envelope, time.Now())
			require.NoError(t, err)
			require.True(t, queued)
			key, err := newPendingEnvelopeKey(envelope.Message.BeaconBlockRoot, envelope)
			require.NoError(t, err)
			job, ok := impl.pending.jobs.Load(key)
			require.True(t, ok)
			job.(*pendingJob[*pendingEnvelopeJob]).msg.finishPendingEnvelope()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			root := common.Hash{1}
			fcu.Blocks[root] = newTestGloasBlock(100, 1)
			envelope := newTestSignedEnvelope(100, root, 1)
			tc.occupy(t, impl, envelope)
			pendingCount, pendingBytes := impl.pending.count.Load(), impl.pendingBytes.Load()
			require.True(t, impl.backgroundImportBytes.TryAcquire(int64(maxBackgroundImportBytes)))

			err := service.ProcessMessage(t.Context(), nil, envelope)

			require.ErrorIs(t, err, ErrIgnore)
			require.Equal(t, pendingCount, impl.pending.count.Load())
			require.Equal(t, pendingBytes, impl.pendingBytes.Load())
			require.False(t, impl.seenEnvelopesCache.Contains(seenEnvelopeKey{root, 1}))
			requireEnvelopeImportReleased(t, fcu, root, 1)
			require.False(t, fcu.PreparationImports.HasPendingEnvelope(root))
			impl.backgroundImportBytes.Release(int64(maxBackgroundImportBytes))
			require.True(t, impl.backgroundImportBytes.TryAcquire(int64(maxBackgroundImportBytes)))
		})
	}
}

func TestExecutionPayloadServiceProcessesEnvelopeWhenBlockArrivesAfterAdmission(t *testing.T) {
	service, forkchoiceMock := setupExecutionPayloadService(t)
	blockRoot := common.Hash{1}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	type call struct {
		checkBlobData   bool
		validatePayload bool
	}
	calls := make(chan call, 2)
	forkchoiceMock.OnExecutionPayloadFn = func(_ context.Context, got *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool) error {
		require.Same(t, envelope, got)
		calls <- call{checkBlobData: checkBlobData, validatePayload: validatePayload}
		return nil
	}

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	require.Empty(t, calls)
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	service.(*executionPayloadService).pending.processPending(t.Context())

	require.Equal(t, call{checkBlobData: true, validatePayload: true}, <-calls)
	require.Empty(t, calls)
	require.Zero(t, service.(*executionPayloadService).pending.count.Load())
	require.Zero(t, service.(*executionPayloadService).pendingBytes.Load())
}

// The envelope was ignored on gossip while its block was unknown, so it was not
// forwarded; once it validates from the pending queue it must be published.
func TestExecutionPayloadServiceRepublishesPendingEnvelopeAfterBlockArrives(t *testing.T) {
	gossipMock := gossipmock.NewMockGossip(gomock.NewController(t))
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), gossipMock)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()
	blockRoot := common.Hash{1}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	gossipMock.EXPECT().RelayBackground(gomock.Any(), gossip.TopicNameExecutionPayload, encoded, gomock.Any()).Return(nil).Times(1)
	impl.pending.processPending(t.Context())

	require.Zero(t, impl.pending.count.Load())
}

func TestExecutionPayloadServiceRepublishesPendingEnvelopeOnItsSlotFork(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 4
	cfg.InitializeForkSchedule()
	now := time.Unix(int64(1_000_000*cfg.SecondsPerSlot), 0)
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, &cfg, func() time.Time { return now })
	envelopeDigest, err := clock.ComputeForkDigest(100 / cfg.SlotsPerEpoch)
	require.NoError(t, err)
	currentDigest, err := clock.CurrentForkDigest()
	require.NoError(t, err)
	require.NotEqual(t, envelopeDigest, currentDigest)

	gossipMock := gossipmock.NewMockGossip(gomock.NewController(t))
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, clock, &cfg, beaconevents.NewEventEmitter(), gossipMock)
	impl := service.(*executionPayloadService)
	impl.pending.stopAndWait()
	blockRoot := common.Hash{1}
	envelope := signEnvelopeWithConfig(&cfg, newTestSignedEnvelope(100, blockRoot, 1), testEnvelopeKey("builder", 1))
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
	gossipMock.EXPECT().RelayBackground(envelopeDigest, gossip.TopicNameExecutionPayload, encoded, gomock.Any()).Return(nil).Times(1)
	impl.pending.processPending(t.Context())

	require.Zero(t, impl.pending.count.Load())
}

func TestExecutionPayloadServicePendingEnvelopePublicationUsesGossipVerdict(t *testing.T) {
	t.Run("gossip validation failure", func(t *testing.T) {
		gossipMock := gossipmock.NewMockGossip(gomock.NewController(t))
		forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
		service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), gossipMock)
		impl := service.(*executionPayloadService)
		impl.pending.stopAndWait()
		blockRoot := common.Hash{1}
		envelope := newTestSignedEnvelope(100, blockRoot, 1)
		forkchoiceMock.ValidateExecutionPayloadEnvelopeForGossipErr = errors.New("invalid signature")

		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
		forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		impl.pending.processPending(t.Context())

		require.False(t, forkchoiceMock.OnExecutionPayloadCalled)
		require.Zero(t, impl.pending.count.Load())
	})

	t.Run("import failure after acceptance", func(t *testing.T) {
		gossipMock := gossipmock.NewMockGossip(gomock.NewController(t))
		forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
		service := NewExecutionPayloadService(t.Context(), newTestHeadSyncedData(t), forkchoiceMock, newTestEnvelopeClock(1_000_000), &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter(), gossipMock)
		impl := service.(*executionPayloadService)
		impl.pending.stopAndWait()
		blockRoot := common.Hash{1}
		envelope := newTestSignedEnvelope(100, blockRoot, 1)
		encoded, err := envelope.EncodeSSZ(nil)
		require.NoError(t, err)
		imported := make(chan struct{})
		forkchoiceMock.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			close(imported)
			return forkchoice.ErrInvalidExecutionPayloadEnvelope
		}

		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
		forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		gossipMock.EXPECT().RelayBackground(gomock.Any(), gossip.TopicNameExecutionPayload, encoded, gomock.Any()).Return(nil).Times(1)
		impl.pending.processPending(t.Context())
		receiveWithTimeout(t, imported, "pending envelope was not imported")

		require.Zero(t, impl.pending.count.Load())
	})
}

func TestExecutionPayloadServiceProcessesEnvelopeWhenBlockArrivesBeforeAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, forkchoiceMock := setupExecutionPayloadService(t)
		blockRoot := common.Hash{1}
		envelope := newTestSignedEnvelope(100, blockRoot, 1)
		forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)
		type importCall struct {
			envelope        *cltypes.SignedExecutionPayloadEnvelope
			checkBlobData   bool
			validatePayload bool
		}
		imports := make(chan importCall, 1)
		forkchoiceMock.OnExecutionPayloadFn = func(_ context.Context, got *cltypes.SignedExecutionPayloadEnvelope, checkBlobData, validatePayload bool) error {
			imports <- importCall{got, checkBlobData, validatePayload}
			return nil
		}

		require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
		select {
		case got := <-imports:
			require.Same(t, envelope, got.envelope)
			require.True(t, got.checkBlobData)
			require.True(t, got.validatePayload)
		case <-time.After(5 * time.Second):
			t.Fatal("payload import did not run")
		}
		claimCtx, cancelClaim := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelClaim()
		_, err := forkchoiceMock.ClaimExecutionPayloadEnvelopeForGossip(claimCtx, blockRoot, 1)
		require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
		synctest.Wait()
		_, finish, available := forkchoiceMock.TryBeginPayloadPreparation(t.Context(), 100, 100)
		require.True(t, available)
		if available {
			finish()
		}
		require.Zero(t, service.(*executionPayloadService).pending.count.Load())
		require.Zero(t, service.(*executionPayloadService).pendingBytes.Load())
	})
}

func TestExecutionPayloadServicePendingByteAdmissionConcurrent(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	impl := &executionPayloadService{
		ctx:             t.Context(),
		forkchoiceStore: forkchoiceMock,
		beaconCfg:       cfg,
		emitters:        beaconevents.NewEventEmitter(),
	}
	impl.pending = impl.newPendingQueue(canceledPendingQueueContext(t))
	impl.pending.stopAndWait()
	envelopeSize := uint64(newTestSignedEnvelope(100, common.Hash{1}, 1).EncodingSizeSSZ())
	impl.pendingBytes.Store(maxPendingEnvelopeBytes - 5*envelopeSize)

	type result struct {
		queued bool
		err    error
	}
	results := make(chan result, 100)
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			queued, err := impl.queuePendingEnvelope(
				common.Hash{byte(i), byte(i >> 8)},
				newTestSignedEnvelope(100, common.Hash{byte(i), byte(i >> 8)}, uint64(i+1)),
				time.Now(),
			)
			results <- result{queued: queued, err: err}
		})
	}
	wg.Wait()
	close(results)

	admitted := 0
	for result := range results {
		if result.queued {
			require.NoError(t, result.err)
			admitted++
			continue
		}
		require.ErrorContains(t, result.err, "capacity reached")
	}
	require.Equal(t, 5, admitted)
	require.Equal(t, int32(5), impl.pending.count.Load())
	require.Equal(t, maxPendingEnvelopeBytes, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceDuplicateAtByteCapacityDoesNotReadmitForkchoice(t *testing.T) {
	service, forkchoiceMock := setupExecutionPayloadService(t)
	var forkchoiceAdmissions atomic.Int32
	forkchoiceMock.OnExecutionPayloadFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
		forkchoiceAdmissions.Add(1)
		return nil
	}
	envelope := newTestSignedEnvelope(100, common.Hash{1}, 1)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)

	impl := service.(*executionPayloadService)
	impl.pendingBytes.Store(maxPendingEnvelopeBytes)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
	require.Equal(t, int32(1), impl.pending.count.Load())
	require.Zero(t, forkchoiceAdmissions.Load())
}

func TestExecutionPayloadServiceConcurrentDuplicateRemovalConservesOwnership(t *testing.T) {
	service, forkchoiceMock := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	blockRoot := common.Hash{1}
	envelope := newTestSignedEnvelope(100, blockRoot, 1)
	queued, err := impl.queuePendingEnvelope(blockRoot, envelope, time.Now())
	require.NoError(t, err)
	require.True(t, queued)
	forkchoiceMock.Blocks[blockRoot] = newTestGloasBlock(100, 1)

	results := make(chan error, 50)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 50 {
			impl.pending.processPending(t.Context())
		}
	})
	for range 50 {
		wg.Go(func() {
			_, err := impl.queuePendingEnvelope(blockRoot, envelope, time.Now())
			results <- err
		})
	}
	wg.Wait()
	close(results)
	for err := range results {
		require.NoError(t, err)
	}
	impl.pending.processPending(t.Context())

	stored := 0
	ownedBytes := uint64(0)
	impl.pending.jobs.Range(func(_, value any) bool {
		stored++
		ownedBytes += value.(*pendingJob[*pendingEnvelopeJob]).msg.ownedBytes
		return true
	})
	require.Equal(t, int32(stored), impl.pending.count.Load())
	require.Equal(t, ownedBytes, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceNames(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)

	names := impl.Names()
	require.Len(t, names, 1)
	require.Equal(t, "execution_payload", names[0])

	require.True(t, impl.IsMyGossipMessage("execution_payload"))
	require.False(t, impl.IsMyGossipMessage("beacon_block"))
}

func TestValidateEnvelopeLimitsDoesNotApplyLegacyDepositRequestMaximum(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxDepositRequestsPerPayload = 1
	envelope := cltypes.NewExecutionPayloadEnvelope(&cfg)
	envelope.ExecutionRequests.Deposits.Append(&solid.DepositRequest{})
	envelope.ExecutionRequests.Deposits.Append(&solid.DepositRequest{})
	envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	require.NoError(t, validateEnvelopeLimits(&cfg, envelope))
}

func TestExecutionPayloadServiceDecodesProgressiveDepositRequestsAboveLegacyGuard(t *testing.T) {
	service, _ := setupExecutionPayloadService(t)
	envelope := newTestSignedEnvelope(100, common.Hash{1}, 1)
	const depositCount = 16_385
	for range depositCount {
		envelope.Message.ExecutionRequests.Deposits.Append(&solid.DepositRequest{})
	}
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Less(t, uint64(len(encoded)), clparams.MaxChunkSize)

	decoded, err := service.DecodeGossipMessage("peer123", encoded, clparams.GloasVersion)
	require.NoError(t, err)
	require.Equal(t, depositCount, decoded.Message.ExecutionRequests.Deposits.Len())
}

func TestValidateEnvelopeLimitsRejectsOversizedRequestsAndWithdrawals(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxWithdrawalsPerPayload = 1
	envelope := cltypes.NewExecutionPayloadEnvelope(&cfg)
	envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](16, 44)
	envelope.Payload.Withdrawals.Append(&cltypes.Withdrawal{})
	envelope.Payload.Withdrawals.Append(&cltypes.Withdrawal{})
	require.Error(t, validateEnvelopeLimits(&cfg, envelope))
}

func TestValidateEnvelopeLimitsRequiresWithdrawalsList(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	envelope := cltypes.NewExecutionPayloadEnvelope(&cfg)
	require.ErrorContains(t, validateEnvelopeLimits(&cfg, envelope), "missing payload withdrawals")

	envelope.Payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	require.NoError(t, validateEnvelopeLimits(&cfg, envelope))
}

func TestExecutionPayloadServiceRejectsEnvelopeForInvalidBlock(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	fcu.InvalidBlocks = map[common.Hash]struct{}{blockRoot: {}}
	malformed := newTestSignedEnvelope(100, blockRoot, 1)
	malformed.Message.Payload.Withdrawals = nil

	for _, envelope := range []*cltypes.SignedExecutionPayloadEnvelope{newTestSignedEnvelope(100, blockRoot, 1), malformed} {
		err := service.ProcessMessage(t.Context(), nil, envelope)
		require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
		require.NotErrorIs(t, err, ErrIgnore)
	}
	impl := service.(*executionPayloadService)
	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func TestExecutionPayloadServiceDropsPendingEnvelopeWhenBlockIsInvalid(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	blockRoot := common.HexToHash("0x1234")
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, blockRoot, 1)), ErrIgnore)
	impl := service.(*executionPayloadService)
	require.Equal(t, int32(1), impl.pending.count.Load())

	fcu.InvalidBlocks = map[common.Hash]struct{}{blockRoot: {}}
	impl.pending.processPending(t.Context())

	require.Zero(t, impl.pending.count.Load())
	require.Zero(t, impl.pendingBytes.Load())
}

func (q *pendingJobQueue[K, M]) stopAndWait() {
	q.cancelLoop()
	q.loopWG.Wait()
}

type duplicatePath struct {
	name  string
	setup func(service *executionPayloadService, fcu *mock_services.ForkChoiceStorageMock, blockRoot common.Hash)
}

func duplicatePaths() []duplicatePath {
	return []duplicatePath{
		{
			name: "seen cache",
			setup: func(service *executionPayloadService, _ *mock_services.ForkChoiceStorageMock, blockRoot common.Hash) {
				service.seenEnvelopesCache.Add(seenEnvelopeKey{blockRoot, 1}, struct{}{})
			},
		},
		{
			name: "claim error",
			setup: func(_ *executionPayloadService, fcu *mock_services.ForkChoiceStorageMock, blockRoot common.Hash) {
				token, _ := fcu.ClaimExecutionPayloadEnvelopeForGossip(context.Background(), blockRoot, 1)
				fcu.FinishExecutionPayloadEnvelopeForGossip(token, true)
			},
		},
		{
			name: "lookup with persisted envelope",
			setup: func(_ *executionPayloadService, fcu *mock_services.ForkChoiceStorageMock, blockRoot common.Hash) {
				fcu.Envelopes[blockRoot] = newTestSignedEnvelope(100, blockRoot, 1)
			},
		},
	}
}

// processDuplicate sends a duplicate of an envelope that this node already holds, through the gossip path
// or through the pending queue, and returns the gossip verdict (nil for the pending path).
func processDuplicate(t *testing.T, service ExecutionPayloadService, fcu *mock_services.ForkChoiceStorageMock, duplicate *cltypes.SignedExecutionPayloadEnvelope, block *cltypes.SignedBeaconBlock, pending bool, path duplicatePath) error {
	t.Helper()
	impl := service.(*executionPayloadService)
	blockRoot := duplicate.Message.BeaconBlockRoot
	if pending {
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, duplicate), ErrIgnore)
		require.Equal(t, int32(1), impl.pending.count.Load())
	}
	fcu.Blocks[blockRoot] = block
	path.setup(impl, fcu, blockRoot)
	if pending {
		impl.pending.processPending(t.Context())
		require.Zero(t, impl.pending.count.Load(), "a duplicate leaves the pending queue")
		return nil
	}
	return service.ProcessMessage(t.Context(), nil, duplicate)
}

func TestExecutionPayloadServiceIgnoresDuplicateWithoutValidation(t *testing.T) {
	blockHash := common.HexToHash("0xb10c")
	for _, pending := range []bool{false, true} {
		for _, path := range duplicatePaths() {
			t.Run(fmt.Sprintf("pending=%v %s", pending, path.name), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					service, fcu := setupExecutionPayloadService(t)
					duplicate := newTestSignedEnvelope(100, common.HexToHash("0x1234"), 1)
					duplicate.Message.Payload.BlockHash = blockHash
					signEnvelope(duplicate, testEnvelopeKey("builder", 1))
					var validations atomic.Int32
					fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
						validations.Add(1)
						return nil
					}

					err := processDuplicate(t, service, fcu, duplicate, newTestGloasBlockWithBidHash(100, 1, blockHash), pending, path)

					if !pending {
						require.ErrorIs(t, err, ErrIgnore)
					}
					require.Zero(t, validations.Load())
					require.False(t, fcu.OnExecutionPayloadCalled)
				})
			})
		}
	}
}

func TestExecutionPayloadServiceCanceledClaimIsNotADuplicate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := setupExecutionPayloadService(t)
		blockRoot, blockHash := common.HexToHash("0x1234"), common.HexToHash("0xb10c")
		fcu.Blocks[blockRoot] = newTestGloasBlockWithBidHash(100, 1, blockHash)
		fcu.ClaimExecutionPayloadEnvelopeForGossipFunc = func(context.Context, common.Hash, uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
			return forkchoice.ExecutionPayloadEnvelopeAdmissionToken{}, context.Canceled
		}
		var validations atomic.Int32
		fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
			validations.Add(1)
			return nil
		}
		envelope := newTestSignedEnvelope(100, blockRoot, 1)
		envelope.Message.Payload.BlockHash = blockHash

		err := service.ProcessMessage(t.Context(), nil, envelope)

		require.ErrorIs(t, err, ErrIgnore)
		require.Zero(t, validations.Load())
	})
}

func invalidatePayloads(fcu *mock_services.ForkChoiceStorageMock) {
	fcu.ExecutionPayloadInvalidatedFunc = func(common.Hash, common.Hash) bool { return true }
}

func TestExecutionPayloadServiceStoredArrival(t *testing.T) {
	for _, path := range duplicatePaths() {
		for _, tc := range []struct {
			name        string
			change      func(*cltypes.SignedExecutionPayloadEnvelope)
			invalidated bool
		}{
			{name: "same envelope"},
			{name: "different signature", change: func(e *cltypes.SignedExecutionPayloadEnvelope) { e.Signature[0] ^= 1 }},
			{name: "different message", change: func(e *cltypes.SignedExecutionPayloadEnvelope) { e.Message.Payload.GasUsed++ }},
			{name: "invalidated", invalidated: true},
		} {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				service, fcu := setupExecutionPayloadService(t)
				impl := service.(*executionPayloadService)
				if tc.invalidated {
					invalidatePayloads(fcu)
				}
				root := common.HexToHash("0xffff")
				envelope := newTestSignedEnvelope(100, root, 1)
				stored := newTestSignedEnvelope(100, root, 1)
				if tc.change != nil {
					tc.change(stored)
				}
				deadline := time.Unix(1_700_000_000, 0)
				// Another import wins after receipt but before the duplicate check.
				impl.now = func() time.Time {
					fcu.SetEnvelope(root, stored)
					fcu.RecordExecutionPayloadArrival(root, 100, deadline)
					return deadline.Add(-time.Millisecond)
				}
				fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
					t.Error("recording a stored receipt must not replay gossip validation")
					return nil
				}
				err := processDuplicate(t, service, fcu, envelope, newTestGloasBlock(100, 1), false, path)
				require.ErrorIs(t, err, ErrIgnore)
				require.False(t, fcu.OnExecutionPayloadCalled)
				require.Equal(t, tc.change == nil && !tc.invalidated, fcu.ExecutionPayloadReceivedBefore(root, deadline))
			})
		}
	}
}

func TestExecutionPayloadServiceQueuedArrival(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		mismatch, seen, admitted bool
		gossip                   bool
		invalidated, rejected    bool
	}{
		{name: "stored by sync"},
		{name: "rejected root", rejected: true},
		{name: "rejected live", gossip: true, rejected: true},
		{name: "seen cache", seen: true},
		{name: "admission already seen", admitted: true},
		{name: "invalidated after storage", invalidated: true},
		{name: "different signature", mismatch: true},
		{name: "seen cache with different signature", seen: true, mismatch: true},
		{name: "validated by gossip", gossip: true},
		{name: "invalidated before live gossip", gossip: true, invalidated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, fcu := setupExecutionPayloadService(t)
			impl := service.(*executionPayloadService)
			root := common.HexToHash("0xffff")
			envelope := newTestSignedEnvelope(100, root, 7)
			deadline := time.Unix(1_700_000_000, 0)
			impl.now = func() time.Time { return deadline.Add(-time.Millisecond) }
			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, envelope), ErrIgnore)
			require.Equal(t, int32(1), impl.pending.count.Load())
			stored := *envelope
			if tc.mismatch {
				stored.Signature[0] ^= 1
			}
			fcu.Blocks[root] = newTestGloasBlock(100, 7)
			fcu.IsEnvelopeRejectedFunc = func(common.Hash) bool { return tc.rejected }
			if tc.invalidated {
				invalidatePayloads(fcu)
			}
			if tc.gossip {
				impl.now = func() time.Time { return deadline }
				require.NoError(t, service.ProcessMessage(t.Context(), nil, &stored))
				requireEnvelopeImportKeptSeen(t, fcu, root, 7)
				require.Equal(t, !tc.invalidated && !tc.rejected, fcu.ExecutionPayloadReceivedBefore(root, deadline), "the attestation can precede the next queue tick")
			} else {
				fcu.SetEnvelope(root, &stored)
				fcu.RecordExecutionPayloadArrival(root, 100, deadline)
			}
			if tc.seen {
				impl.seenEnvelopesCache.Add(seenEnvelopeKey{root, 7}, struct{}{})
			}
			if tc.admitted {
				token, err := fcu.EnvelopeGossipAdmissions.TryClaim(root, 7)
				require.NoError(t, err)
				fcu.EnvelopeGossipAdmissions.Finish(token, true)
				var checks int
				fcu.HasEnvelopeFunc = func(common.Hash) bool { checks++; return checks > 1 }
			}
			impl.pending.processPending(t.Context())
			require.Zero(t, impl.pending.count.Load())
			require.Equal(t, tc.gossip, fcu.OnExecutionPayloadCalled)
			require.Equal(t, !tc.mismatch && !tc.invalidated && !tc.rejected, fcu.ExecutionPayloadReceivedBefore(root, deadline))
		})
	}
}

func TestExecutionPayloadServiceDuplicateSkipsRead(t *testing.T) {
	service, fcu := setupExecutionPayloadService(t)
	impl := service.(*executionPayloadService)
	root := common.Hash{1}
	envelope := newTestSignedEnvelope(100, root, 7)
	block := newTestGloasBlock(100, 7)
	fcu.SetEnvelope(root, envelope)
	fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
		t.Error("unexpected stored envelope lookup")
		return nil, nil
	}
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{2}
	require.False(t, impl.handleDuplicate(block, envelope, time.Now(), false))
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = envelope.Message.Payload.BlockHash
	invalidatePayloads(fcu)
	require.False(t, impl.handleDuplicate(block, envelope, time.Now(), false))
	fcu.ExecutionPayloadInvalidatedFunc = nil
	fcu.RecordGossipEnvelope(envelope)
	deadline := time.Now()
	require.False(t, impl.handleDuplicate(block, envelope, deadline.Add(-time.Millisecond), false))
	require.True(t, fcu.ExecutionPayloadReceivedBefore(root, deadline))
}

func TestExecutionPayloadServiceQueuedDuringImport(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		mismatch, invalidated bool
	}{
		{name: "matching copy"},
		{name: "different signature", mismatch: true},
		{name: "invalidated", invalidated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				service, fcu := setupExecutionPayloadService(t)
				impl := service.(*executionPayloadService)
				if tc.invalidated {
					invalidatePayloads(fcu)
				}
				root := common.Hash{1}
				envelope := newTestSignedEnvelope(100, root, 7)
				fcu.Blocks[root] = newTestGloasBlock(100, 7)
				deadline := time.Now()
				impl.now = func() time.Time { return deadline }
				release := make(chan struct{})
				fcu.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
					<-release
					fcu.SetEnvelope(root, envelope)
					return nil
				}
				require.NoError(t, service.ProcessMessage(t.Context(), nil, envelope))
				defer close(release)
				synctest.Wait()
				require.False(t, fcu.HasEnvelope(root))

				// The earlier copy finishes queueing after gossip validation.
				early := *envelope
				if tc.mismatch {
					early.Signature[0] ^= 1
				}
				queued, err := impl.queuePendingEnvelope(root, &early, deadline.Add(-time.Millisecond))
				require.NoError(t, err)
				require.True(t, queued)
				impl.pending.processPending(t.Context())
				require.Zero(t, impl.pending.count.Load())
				require.Equal(t, !tc.mismatch && !tc.invalidated, fcu.ExecutionPayloadReceivedBefore(root, deadline))
			})
		})
	}
}

func TestExecutionPayloadServiceReversedEnqueue(t *testing.T) {
	for _, path := range []string{"signed", "pending"} {
		t.Run(path, func(t *testing.T) {
			service, fcu := newPendingEnvelopeTestService(t)
			root := common.Hash{1}
			e := newTestSignedEnvelope(100, root, 7)
			deadline := time.Now()
			early := deadline.Add(-time.Millisecond)
			queued, err := service.queuePendingEnvelope(root, e, deadline)
			require.NoError(t, err)
			require.True(t, queued)
			require.True(t, fcu.PreparationImports.HasPendingEnvelope(root))
			owned := service.pendingBytes.Load()
			key, err := newPendingEnvelopeKey(root, e)
			require.NoError(t, err)
			job, _ := service.pending.jobs.Load(key)
			created := job.(*pendingJob[*pendingEnvelopeJob]).creationTime

			if path == "signed" {
				different := *e
				different.Signature[0] ^= 1
				fcu.RecordGossipEnvelope(&different)
			}
			// The first delivery was delayed before it reached the queue.
			duplicate := *e
			if path == "signed" {
				queued, err = service.queueSignedEnvelope(root, nil, &duplicate, early)
			} else {
				queued, err = service.queuePendingEnvelope(root, &duplicate, early)
			}
			require.NoError(t, err)
			require.False(t, queued)
			queued, err = service.queuePendingEnvelope(root, e, deadline.Add(time.Second))
			require.NoError(t, err)
			require.False(t, queued)
			require.Equal(t, int32(1), service.pending.count.Load())
			require.Equal(t, owned, service.pendingBytes.Load())
			current, _ := service.pending.jobs.Load(key)
			require.Equal(t, created, current.(*pendingJob[*pendingEnvelopeJob]).creationTime)
			require.Equal(t, early, service.earliestQueuedArrival(root, e, deadline))
			require.False(t, fcu.ExecutionPayloadReceivedBefore(root, deadline), "replacement alone does not validate the envelope")
			fcu.Blocks[root] = newTestGloasBlock(100, 7)
			fcu.SetEnvelope(root, e)
			service.pending.processPending(t.Context())
			require.True(t, fcu.ExecutionPayloadReceivedBefore(root, deadline))
			require.Zero(t, service.pending.count.Load())
			require.Zero(t, service.pendingBytes.Load())
			require.False(t, fcu.PreparationImports.HasPendingEnvelope(root))
		})
	}
}

func TestExecutionPayloadServiceEarlierCopyDuringPendingValidation(t *testing.T) {
	service, fcu := newPendingEnvelopeTestService(t)
	root := common.Hash{1}
	e := newTestSignedEnvelope(100, root, 7)
	deadline := time.Now()
	queued, err := service.queuePendingEnvelope(root, e, deadline)
	require.NoError(t, err)
	require.True(t, queued)
	fcu.Blocks[root] = newTestGloasBlock(100, 7)
	fcu.ValidateExecutionPayloadEnvelopeForGossipFunc = func(*cltypes.SignedExecutionPayloadEnvelope) error {
		// The retry has already read its timestamp and acquired admission.
		queued, err := service.queuePendingEnvelope(root, e, deadline.Add(-time.Millisecond))
		require.NoError(t, err)
		require.False(t, queued)
		return nil
	}
	imports := 0
	fcu.OnExecutionPayloadAtFn = func(_ context.Context, _ *cltypes.SignedExecutionPayloadEnvelope, _, _ bool, at time.Time) error {
		require.Equal(t, deadline.Add(-time.Millisecond), at)
		require.True(t, fcu.ExecutionPayloadReceivedBefore(root, deadline))
		imports++
		return nil
	}
	service.pending.processPending(t.Context())
	service.pending.processPending(t.Context())
	require.True(t, fcu.ExecutionPayloadReceivedBefore(root, deadline))
	require.Equal(t, 1, imports)
	require.Zero(t, service.pending.count.Load())
	require.Zero(t, service.pendingBytes.Load())
}

func TestExecutionPayloadServiceQueuedLaterThanLive(t *testing.T) {
	service, _ := newPendingEnvelopeTestService(t)
	root := common.Hash{1}
	e := newTestSignedEnvelope(100, root, 7)
	live := time.Now()
	queued, err := service.queuePendingEnvelope(root, e, live.Add(time.Second))
	require.NoError(t, err)
	require.True(t, queued)
	require.Equal(t, live, service.earliestQueuedArrival(root, e, live))
}

func TestExecutionPayloadServiceUnrelatedQueueKeepsArrival(t *testing.T) {
	for _, invalidated := range []bool{false, true} {
		arrival := func(unrelated bool) bool {
			service, fcu := newPendingEnvelopeTestService(t)
			if invalidated {
				invalidatePayloads(fcu)
			}
			if unrelated {
				queued, err := service.queuePendingEnvelope(common.Hash{2}, newTestSignedEnvelope(100, common.Hash{2}, 7), time.Now())
				require.NoError(t, err)
				require.True(t, queued)
			}
			root := common.Hash{1}
			fcu.Blocks[root] = newTestGloasBlock(100, 7)
			require.NoError(t, service.ProcessMessage(t.Context(), nil, newTestSignedEnvelope(100, root, 7)))
			requireEnvelopeImportKeptSeen(t, fcu, root, 7)
			return fcu.ExecutionPayloadReceivedBefore(root, time.Now().Add(time.Second))
		}
		require.Equal(t, !invalidated, arrival(false))
		require.Equal(t, !invalidated, arrival(true), "an unrelated queued envelope must not change the result")
	}
}

func TestExecutionPayloadServiceQueuedReadRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, fcu := newPendingEnvelopeTestService(t)
		root := common.Hash{1}
		e := newTestSignedEnvelope(100, root, 7)
		deadline := time.Now()
		queued, err := service.queuePendingEnvelope(root, e, deadline.Add(-time.Millisecond))
		require.NoError(t, err)
		require.True(t, queued)
		fcu.Blocks[root] = newTestGloasBlock(100, 7)
		fcu.SetEnvelope(root, e)
		service.seenEnvelopesCache.Add(seenEnvelopeKey{root, 7}, struct{}{})
		reads := 0
		fcu.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
			reads++
			if reads == 1 {
				return nil, errors.New("temporary read failure")
			}
			return e, nil
		}
		service.pending.processPending(t.Context())
		time.Sleep(pendingEnvelopeLookupRetryInterval - time.Nanosecond)
		service.pending.processPending(t.Context())
		require.Equal(t, 1, reads)
		require.Equal(t, int32(1), service.pending.count.Load())
		time.Sleep(time.Nanosecond)
		service.pending.processPending(t.Context())
		require.Equal(t, 2, reads)
		require.Zero(t, service.pending.count.Load())
		require.True(t, fcu.ExecutionPayloadReceivedBefore(root, deadline))
	})
}

func TestExecutionPayloadServiceStoredIdentity(t *testing.T) {
	for _, path := range duplicatePaths() {
		t.Run(path.name, func(t *testing.T) {
			s, f := newPendingEnvelopeTestService(t)
			root := common.Hash{1}
			stored := newTestSignedEnvelope(100, root, 1)
			f.Blocks[root] = newTestGloasBlock(100, 1)
			path.setup(s, f, root)
			f.SetEnvelope(root, stored)
			reads := 0
			f.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
				reads++
				return stored, nil
			}
			for i := range 20 {
				other := *stored
				other.Signature[0] ^= byte(i + 1)
				require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, &other), ErrIgnore)
			}
			deadline := time.Now().Add(time.Second)
			require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, stored), ErrIgnore)
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.Equal(t, 1, reads)
		})
	}
}

func TestExecutionPayloadServiceLiveReadFailure(t *testing.T) {
	for _, mode := range []string{"seen", "second lookup", "held on second lookup"} {
		t.Run(mode, func(t *testing.T) {
			s, f := newPendingEnvelopeTestService(t)
			root := common.Hash{1}
			env := newTestSignedEnvelope(100, root, 1)
			f.Blocks[root] = newTestGloasBlock(100, 1)
			f.SetEnvelope(root, env)
			if mode == "seen" {
				s.seenEnvelopesCache.Add(seenEnvelopeKey{root, 1}, struct{}{})
			}
			reads := 0
			f.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
				reads++
				if reads == 1 {
					if mode == "held on second lookup" {
						f.RecordGossipEnvelope(env)
					}
					return nil, errors.New("temporary read failure")
				}
				return env, nil
			}
			deadline := time.Now()
			s.now = func() time.Time { return deadline.Add(-time.Millisecond) }
			require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, env), ErrIgnore)
			require.Equal(t, 1, reads)
			if mode != "seen" {
				token, claimErr := f.EnvelopeGossipAdmissions.TryClaim(root, 1)
				require.NoError(t, claimErr, "a failed second lookup must release the seen admission")
				f.EnvelopeGossipAdmissions.Finish(token, false)
			}
			if mode != "held on second lookup" {
				require.False(t, f.ExecutionPayloadReceivedBefore(root, deadline))
				s.pending.processPending(t.Context())
			}
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.Zero(t, s.pending.count.Load())
		})
	}
}

func TestExecutionPayloadServiceEarlierQueuedDuringRead(t *testing.T) {
	for _, mode := range []string{"before live", "during queued read"} {
		t.Run(mode, func(t *testing.T) {
			s, f := newPendingEnvelopeTestService(t)
			root := common.Hash{1}
			env := newTestSignedEnvelope(100, root, 1)
			deadline := time.Now()
			f.Blocks[root] = newTestGloasBlock(100, 1)
			f.SetEnvelope(root, env)
			queue := func(at time.Time) { _, err := s.queuePendingEnvelope(root, env, at); require.NoError(t, err) }
			early := deadline.Add(-time.Millisecond)
			if mode == "before live" {
				queue(early)
				f.RecordExecutionPayloadArrival(root, 100, deadline)
				s.now = func() time.Time { return deadline.Add(time.Second) }
				s.seenEnvelopesCache.Add(seenEnvelopeKey{root, 1}, struct{}{})
				require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, env), ErrIgnore)
			} else {
				queue(deadline)
				s.seenEnvelopesCache.Add(seenEnvelopeKey{root, 1}, struct{}{})
				f.ReadEnvelopeFromDiskFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
					queue(early)
					return env, nil
				}
				s.pending.processPending(t.Context())
			}
			require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
			s.pending.processPending(t.Context())
			require.Zero(t, s.pending.count.Load())
		})
	}
}

func TestExecutionPayloadServiceEarlierDuringWorkerImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f := newPendingEnvelopeTestService(t)
		root := common.Hash{1}
		env := newTestSignedEnvelope(100, root, 1)
		deadline := time.Now()
		f.Blocks[root] = newTestGloasBlock(100, 1)
		release := make(chan struct{})
		f.OnExecutionPayloadAtFn = func(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool, time.Time) error {
			<-release
			return nil
		}
		_, err := s.queuePendingEnvelope(root, env, deadline)
		require.NoError(t, err)
		go s.pending.processPending(t.Context())
		synctest.Wait()
		_, err = s.queuePendingEnvelope(root, env, deadline.Add(-time.Millisecond))
		close(release)
		require.NoError(t, err)
		synctest.Wait()
		time.Sleep(pendingEnvelopeExpiry + time.Second)
		s.pending.processPending(t.Context())
		require.Zero(t, s.pending.count.Load())
		require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
	})
}

func TestStoredEnvelopeEndsReplayCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f := newPendingEnvelopeTestService(t)
		root := common.Hash{1}
		env := newTestSignedEnvelope(100, root, 1)
		deadline := time.Now()
		_, err := s.queuePendingEnvelope(root, env, deadline.Add(-time.Millisecond))
		require.NoError(t, err)
		f.Blocks[root] = newTestGloasBlock(100, 1)
		f.ValidateExecutionPayloadEnvelopeForGossipErr = forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed
		s.pending.processPending(t.Context())
		require.Equal(t, int32(1), s.pending.count.Load())
		f.SetEnvelope(root, env)
		f.RecordExecutionPayloadArrival(root, 100, deadline)
		time.Sleep(pendingEnvelopeCheckInterval)
		s.pending.processPending(t.Context())
		require.True(t, f.ExecutionPayloadReceivedBefore(root, deadline))
		require.Zero(t, s.pending.count.Load())
	})
}

func TestConcurrentStoredEnvelopeReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f := newPendingEnvelopeTestService(t)
		root := common.Hash{1}
		env := newTestSignedEnvelope(100, root, 1)
		f.SetEnvelope(root, env)
		release := make(chan struct{})
		var reads atomic.Int32
		f.ReadEnvelopeForAdmissionFunc = func(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
			reads.Add(1)
			<-release
			return env, nil
		}
		results := make(chan error, 2)
		for range 2 {
			go func() { _, err := s.storedEnvelopeHash(root); results <- err }()
		}
		synctest.Wait()
		close(release)
		require.NoError(t, <-results)
		require.NoError(t, <-results)
		require.Equal(t, int32(1), reads.Load())
		f.DeleteEnvelope(root)
		f.ReadEnvelopeForAdmissionFunc = nil
		_, err := s.storedEnvelopeHash(root)
		require.Error(t, err, "a cached hash cannot prove storage after removal")
	})
}

func TestDuplicateRetryNeedsMatchingBidAndStorage(t *testing.T) {
	s, f := newPendingEnvelopeTestService(t)
	root := common.Hash{1}
	block := newTestGloasBlock(100, 1)
	env := newTestSignedEnvelope(100, root, 1)
	now := time.Now()
	s.retryLiveDuplicate(block, env, now)
	require.Zero(t, s.pending.count.Load(), "the stored copy disappeared")
	f.SetEnvelope(root, env)
	block.Block.Body.SignedExecutionPayloadBid.Message.BlockHash[0] ^= 1
	s.retryLiveDuplicate(block, env, now)
	require.Zero(t, s.pending.count.Load(), "different bid")
	require.False(t, s.handleDuplicate(block, env, now, true))
	require.False(t, f.ExecutionPayloadReceivedBefore(root, now.Add(time.Second)))
}

func TestHeldEnvelopeDuringReplayCooldown(t *testing.T) {
	for _, match := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s, f := newPendingEnvelopeTestService(t)
			root := common.Hash{1}
			env := newTestSignedEnvelope(100, root, 1)
			deadline := time.Now()
			_, err := s.queuePendingEnvelope(root, env, deadline.Add(-time.Millisecond))
			require.NoError(t, err)
			f.Blocks[root] = newTestGloasBlock(100, 1)
			f.ValidateExecutionPayloadEnvelopeForGossipErr = forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed
			s.pending.processPending(t.Context())
			held := *env
			if !match {
				held.Signature[0] ^= 1
			}
			f.RecordGossipEnvelope(&held)
			time.Sleep(pendingEnvelopeCheckInterval)
			s.pending.processPending(t.Context())
			require.Equal(t, match, f.ExecutionPayloadReceivedBefore(root, deadline))
			require.False(t, f.HasEnvelope(root))
			require.Equal(t, int32(1), s.pending.count.Load(), "timing credit must not consume the import job")
		})
	}
}
