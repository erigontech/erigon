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
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

type blockingPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	active  atomic.Int32
	max     atomic.Int32
	started chan struct{}
	release chan struct{}
}

type panickingPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
}

func (*panickingPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	panic("validation panic")
}

func (f *blockingPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(ctx context.Context, _ *cltypes.PayloadAttestationMessage, _ forkchoice.PayloadAttestationSignatureVerifier) error {
	active := f.active.Add(1)
	defer f.active.Add(-1)
	for {
		maxActive := f.max.Load()
		if active <= maxActive || f.max.CompareAndSwap(maxActive, active) {
			break
		}
	}
	f.started <- struct{}{}
	select {
	case <-f.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type retryPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	calls        atomic.Int32
	firstStarted chan struct{}
	releaseFirst chan struct{}
}

type signatureVerifierPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	verifiers   chan forkchoice.PayloadAttestationSignatureVerifier
	signature   []byte
	signingRoot []byte
	publicKey   []byte
}

func (f *signatureVerifierPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(
	ctx context.Context,
	_ *cltypes.PayloadAttestationMessage,
	verifySignature forkchoice.PayloadAttestationSignatureVerifier,
) error {
	f.verifiers <- verifySignature
	if verifySignature == nil {
		return nil
	}
	return verifySignature(ctx, f.signature, f.signingRoot, f.publicKey)
}

func receivePayloadAttestationVerifier(t *testing.T, verifiers <-chan forkchoice.PayloadAttestationSignatureVerifier) forkchoice.PayloadAttestationSignatureVerifier {
	t.Helper()
	select {
	case verifier := <-verifiers:
		return verifier
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for signature verifier")
		return nil
	}
}

type retryablePayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	first error
	calls atomic.Int32
}

func (f *retryablePayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	if f.calls.Add(1) == 1 {
		return f.first
	}
	return nil
}

type candidatePayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	started chan byte
	release chan struct{}
}

func (f *candidatePayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(_ context.Context, msg *cltypes.PayloadAttestationMessage, _ forkchoice.PayloadAttestationSignatureVerifier) error {
	candidate := msg.Signature[0]
	f.started <- candidate
	<-f.release
	if candidate != 3 {
		return errors.New("invalid signature")
	}
	return nil
}

func (f *retryPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	if f.calls.Add(1) == 1 {
		close(f.firstStarted)
		<-f.releaseFirst
		return errors.New("invalid signature")
	}
	return nil
}

func setupPayloadAttestationService(t *testing.T, ctrl *gomock.Controller) (*payloadAttestationService, *mock_services.ForkChoiceStorageMock, *eth_clock.MockEthereumClock) {
	forkchoiceMock := mock_services.NewForkChoiceStorageMock(t)
	ethClockMock := eth_clock.NewMockEthereumClock(ctrl)
	ethClockMock.EXPECT().GenesisTime().Return(uint64(0)).AnyTimes()
	ethClockMock.EXPECT().GetSlotTime(gomock.Any()).DoAndReturn(func(slot uint64) time.Time {
		return time.Unix(int64(slot*12), 0)
	}).AnyTimes()
	ethClockMock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(uint64(0)).AnyTimes()
	ethClockMock.EXPECT().StateVersionByEpoch(gomock.Any()).Return(clparams.GloasVersion).AnyTimes()

	seenCache, err := lru.New[seenPayloadAttestationKey, struct{}]("seen_payload_attestations", seenPayloadAttestationCacheSize)
	require.NoError(t, err)

	service := &payloadAttestationService{
		forkchoiceStore:       forkchoiceMock,
		ethClock:              ethClockMock,
		netCfg:                nil, // Not used in current implementation
		seenAttestationsCache: seenCache,
		emitters:              beaconevents.NewEventEmitter(),
		epbsPool:              pool.NewEpbsPool(),
		validationAdmission:   make(chan struct{}, maxConcurrentPayloadAttestationValidations),
		now:                   func() time.Time { return time.Unix(100*12+6, 0) },
	}
	service.pending = service.newPendingQueue(canceledPendingQueueContext(t))
	service.pending.stopAndWait()

	return service, forkchoiceMock, ethClockMock
}

func TestPayloadAttestationServiceEventUsesForkOfSlot(t *testing.T) {
	service, _, _ := setupPayloadAttestationService(t, gomock.NewController(t))
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch, cfg.HezeForkEpoch = cfg.FuluForkEpoch+1, cfg.FuluForkEpoch+2
	cfg.InitializeForkSchedule()
	service.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	events := make(chan *beaconevents.EventStream, 1)
	subscription := service.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()

	hezeSlot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	for slot, version := range map[uint64]string{hezeSlot - 1: "gloas", hezeSlot: "heze"} {
		msg := newTestPayloadAttestationMessage(slot, 42, common.Hash{1})
		service.commitPayloadAttestation(seenPayloadAttestationKey{slot: slot, validatorIndex: 42}, msg)
		require.Equal(t, &beaconevents.VersionedPayloadAttestationMessage{Version: version, Data: msg}, (<-events).Data)
	}
}

func TestPayloadAttestationServiceSelectsSignatureVerifierByIngress(t *testing.T) {
	saveSignatureGlobals(t)
	var batchCalls atomic.Int32
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		batchCalls.Add(1)
		return true, nil
	})

	setup := func(t *testing.T) (*payloadAttestationService, *signatureVerifierPayloadAttestationForkchoice, *cltypes.PayloadAttestationMessage, common.Hash) {
		ctrl := gomock.NewController(t)
		service, fcu, _ := setupPayloadAttestationService(t, ctrl)
		root := common.HexToHash("0x1234")
		msg := newTestPayloadAttestationMessage(100, 42, root)
		fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
		forkchoiceStore := &signatureVerifierPayloadAttestationForkchoice{
			ForkChoiceStorage: fcu,
			verifiers:         make(chan forkchoice.PayloadAttestationSignatureVerifier, 1),
			signature:         []byte{1},
			signingRoot:       []byte{2},
			publicKey:         []byte{3},
		}
		service.forkchoiceStore = forkchoiceStore
		batchVerifier := NewBatchSignatureVerifier(t.Context(), nil)
		batchVerifier.Start()
		service.batchSignatureVerifier = batchVerifier
		return service, forkchoiceStore, msg, root
	}
	t.Run("gossip", func(t *testing.T) {
		service, forkchoiceStore, msg, _ := setup(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, service.ProcessMessage(ctx, nil, msg))
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		require.Equal(t, int32(1), batchCalls.Load())
	})

	t.Run("REST", func(t *testing.T) {
		batchCalls.Store(0)
		service, forkchoiceStore, msg, _ := setup(t)
		require.NoError(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return nil }))
		require.Nil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		require.Zero(t, batchCalls.Load())
	})

	t.Run("pending", func(t *testing.T) {
		batchCalls.Store(0)
		service, forkchoiceStore, msg, root := setup(t)
		require.Equal(t, pendingJobRemove, service.tryProcessPendingAttestation(t.Context(), pendingPayloadAttestationKey{blockRoot: root}, msg))
		require.Nil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		require.Zero(t, batchCalls.Load())
	})
}

func TestPayloadAttestationServiceBatchSignatureOutcomes(t *testing.T) {
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	signingRoot := make([]byte, 32)
	otherRoot := make([]byte, 32)
	signingRoot[0], otherRoot[0] = 1, 2
	publicKey := bls.CompressPublicKey(key.PublicKey())
	validSignature := key.Sign(signingRoot).Bytes()
	invalidSignature := key.Sign(otherRoot).Bytes()

	setup := func(t *testing.T, signature []byte, startVerifier bool) (*payloadAttestationService, *cltypes.PayloadAttestationMessage, *BatchSignatureVerifier, *signatureVerifierPayloadAttestationForkchoice) {
		ctrl := gomock.NewController(t)
		service, fcu, _ := setupPayloadAttestationService(t, ctrl)
		blockRoot := common.HexToHash("0x1234")
		msg := newTestPayloadAttestationMessage(100, 42, blockRoot)
		fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
		forkchoiceStore := &signatureVerifierPayloadAttestationForkchoice{
			ForkChoiceStorage: fcu,
			verifiers:         make(chan forkchoice.PayloadAttestationSignatureVerifier, 1),
			signature:         signature,
			signingRoot:       signingRoot,
			publicKey:         publicKey,
		}
		service.forkchoiceStore = forkchoiceStore
		banStarted := make(chan struct{})
		releaseBan := make(chan struct{})
		t.Cleanup(func() { close(releaseBan) })
		batchVerifier := NewBatchSignatureVerifier(t.Context(), &blockingBanSentinel{
			started: banStarted,
			release: releaseBan,
		})
		if startVerifier {
			batchVerifier.Start()
		}
		service.batchSignatureVerifier = batchVerifier
		return service, msg, batchVerifier, forkchoiceStore
	}

	t.Run("invalid gossip is rejected", func(t *testing.T) {
		service, msg, _, _ := setup(t, invalidSignature, true)
		err := service.ProcessMessage(t.Context(), nil, msg)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrIgnore)
		require.NotContains(t, strings.ToLower(err.Error()), "ignore")
	})

	t.Run("valid gossip is accepted", func(t *testing.T) {
		service, msg, _, _ := setup(t, validSignature, true)
		require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
	})

	t.Run("invalid batch enables immediate verification for its slot only", func(t *testing.T) {
		service, msg, _, forkchoiceStore := setup(t, invalidSignature, true)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err := service.ProcessMessage(ctx, nil, msg)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrIgnore)
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))

		batchVerifier := NewBatchSignatureVerifier(t.Context(), nil)
		service.batchSignatureVerifier = batchVerifier
		sameSlot := newTestPayloadAttestationMessage(msg.Data.Slot, msg.ValidatorIndex+1, msg.Data.BeaconBlockRoot)
		require.NoError(t, service.validatePayloadAttestation(ctx, sameSlot, true))
		require.Nil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		require.Empty(t, batchVerifier.payloadAttestationVerify)

		nextSlotCtx, nextSlotCancel := context.WithCancel(ctx)
		nextSlot := newTestPayloadAttestationMessage(msg.Data.Slot+1, msg.ValidatorIndex+2, msg.Data.BeaconBlockRoot)
		nextSlotResult := make(chan error, 1)
		go func() {
			nextSlotResult <- service.validatePayloadAttestation(nextSlotCtx, nextSlot, true)
		}()
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		waitForQueuedVerification(t, batchVerifier.payloadAttestationVerify, 1)
		nextSlotCancel()
		select {
		case err := <-nextSlotResult:
			require.ErrorIs(t, err, ErrIgnore)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for next-slot validation")
		}
	})

	t.Run("raw fallback error enables immediate verification", func(t *testing.T) {
		saveSignatureGlobals(t)
		rawErr := errors.New("malformed signature")
		blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return false, rawErr })
		service, msg, _, forkchoiceStore := setup(t, validSignature, true)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err := service.ProcessMessage(ctx, nil, msg)
		require.ErrorIs(t, err, rawErr)
		require.NotErrorIs(t, err, ErrIgnore)
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		next := newTestPayloadAttestationMessage(msg.Data.Slot, msg.ValidatorIndex+1, msg.Data.BeaconBlockRoot)
		require.NoError(t, service.validatePayloadAttestation(ctx, next, true))
		require.Nil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
	})

	t.Run("older invalid result does not replace newer fallback slot", func(t *testing.T) {
		service, msg, batchVerifier, forkchoiceStore := setup(t, invalidSignature, false)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		startVerification := func(msg *cltypes.PayloadAttestationMessage) chan error {
			result := make(chan error, 1)
			go func() {
				result <- service.validatePayloadAttestation(ctx, msg, true)
			}()
			require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
			waitForQueuedVerification(t, batchVerifier.payloadAttestationVerify, 1)
			return result
		}
		takeQueuedVerification := func() *AggregateVerificationData {
			select {
			case queued := <-batchVerifier.payloadAttestationVerify:
				return queued
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting to drain payload attestation verification")
				return nil
			}
		}
		completeInvalidVerification := func(queued *AggregateVerificationData, result <-chan error) {
			callbacks, err := batchVerifier.processSignatureVerification([]*AggregateVerificationData{queued})
			require.ErrorIs(t, err, ErrInvalidBlsSignature)
			require.Empty(t, callbacks)
			select {
			case err := <-result:
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrIgnore)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for invalid payload attestation result")
			}
		}

		older := newTestPayloadAttestationMessage(msg.Data.Slot, msg.ValidatorIndex+1, msg.Data.BeaconBlockRoot)
		olderResult := startVerification(older)
		olderVerification := takeQueuedVerification()
		newer := newTestPayloadAttestationMessage(msg.Data.Slot+1, msg.ValidatorIndex, msg.Data.BeaconBlockRoot)
		newerResult := startVerification(newer)
		newerVerification := takeQueuedVerification()
		completeInvalidVerification(newerVerification, newerResult)
		completeInvalidVerification(olderVerification, olderResult)

		latest := newTestPayloadAttestationMessage(newer.Data.Slot, msg.ValidatorIndex+2, msg.Data.BeaconBlockRoot)
		require.NoError(t, service.validatePayloadAttestation(ctx, latest, true))
		require.Nil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
	})

	t.Run("cancellation is retryable ignore", func(t *testing.T) {
		service, msg, batchVerifier, forkchoiceStore := setup(t, invalidSignature, false)
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			result <- service.validatePayloadAttestation(ctx, msg, true)
		}()
		waitForQueuedVerification(t, batchVerifier.payloadAttestationVerify, 1)
		cancel()
		var err error
		select {
		case err = <-result:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for canceled payload attestation validation")
		}
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorIs(t, err, ErrAttestationRetryable)

		queued := <-batchVerifier.payloadAttestationVerify
		<-queued.waiterDone
		callbacks, err := batchVerifier.processSignatureVerification([]*AggregateVerificationData{queued})
		require.ErrorIs(t, err, ErrInvalidBlsSignature)
		require.Empty(t, callbacks)
		require.Empty(t, batchVerifier.peerBanQueue)
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))

		nextCtx, nextCancel := context.WithCancel(t.Context())
		defer nextCancel()
		next := newTestPayloadAttestationMessage(msg.Data.Slot, msg.ValidatorIndex+1, msg.Data.BeaconBlockRoot)
		nextResult := make(chan error, 1)
		go func() {
			nextResult <- service.validatePayloadAttestation(nextCtx, next, true)
		}()
		require.NotNil(t, receivePayloadAttestationVerifier(t, forkchoiceStore.verifiers))
		waitForQueuedVerification(t, batchVerifier.payloadAttestationVerify, 1)
		nextCancel()
		select {
		case err := <-nextResult:
			require.ErrorIs(t, err, ErrIgnore)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for validation after cancellation")
		}
	})
}

func TestPayloadAttestationServiceBoundsKnownBlockValidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	service.validationAdmission = make(chan struct{}, 1)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	blockingForkchoice := &blockingPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan struct{}, 1),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = blockingForkchoice
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- service.ProcessMessage(context.Background(), nil, &cltypes.PayloadAttestationMessage{
			ValidatorIndex: 1,
			Data:           &cltypes.PayloadAttestationData{Slot: 100, BeaconBlockRoot: blockRoot},
		})
	}()
	<-blockingForkchoice.started

	secondCtx, cancelSecond := context.WithCancel(context.Background())
	cancelSecond()
	err := service.ProcessMessage(secondCtx, nil, &cltypes.PayloadAttestationMessage{
		ValidatorIndex: 2,
		Data:           &cltypes.PayloadAttestationData{Slot: 100, BeaconBlockRoot: blockRoot},
	})
	require.ErrorIs(t, err, ErrIgnore)
	close(blockingForkchoice.release)
	require.NoError(t, <-firstDone)
}

func TestPayloadAttestationServiceReleasesAdmissionAfterValidationPanic(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	service.validationAdmission = make(chan struct{}, 1)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.forkchoiceStore = &panickingPayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = service.ProcessMessage(context.Background(), nil, msg)
	}()

	require.Equal(t, "validation panic", recovered)
	require.Empty(t, service.validationAdmission)
	service.forkchoiceStore = fcu
	require.NoError(t, service.ProcessMessage(context.Background(), nil, msg))
}

func TestPayloadAttestationServiceBackpressuresInsteadOfDroppingValidCandidate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	service.validationAdmission = make(chan struct{}, 1)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	validations := &candidatePayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan byte, 2),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = validations
	invalid := newTestPayloadAttestationMessage(100, 1, blockRoot)
	invalid.Signature[0] = 1
	firstResult := make(chan error, 1)
	go func() { firstResult <- service.ProcessMessage(context.Background(), nil, invalid) }()
	require.Equal(t, byte(1), <-validations.started)

	valid := newTestPayloadAttestationMessage(100, 1, blockRoot)
	valid.Signature[0] = 3
	secondResult := make(chan error, 1)
	go func() { secondResult <- service.ProcessMessage(context.Background(), nil, valid) }()
	select {
	case err := <-secondResult:
		close(validations.release)
		t.Fatalf("valid candidate returned before admission was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(validations.release)
	require.Error(t, <-firstResult)
	require.NoError(t, <-secondResult)
}

func TestPayloadAttestationServiceDoesNotDropValidCandidateBehindInvalidCandidates(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	blockingForkchoice := &candidatePayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan byte, 3),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = blockingForkchoice
	results := make(chan error, 3)
	for candidate := byte(1); candidate <= 3; candidate++ {
		msg := newTestPayloadAttestationMessage(100, 1, blockRoot)
		msg.Signature[0] = candidate
		go func() { results <- service.ProcessMessage(context.Background(), nil, msg) }()
		if candidate == 1 {
			require.Equal(t, byte(1), <-blockingForkchoice.started)
		}
	}
	for range 2 {
		select {
		case <-blockingForkchoice.started:
		case <-time.After(time.Second):
			close(blockingForkchoice.release)
			t.Fatal("candidate was dropped before validation")
		}
	}
	close(blockingForkchoice.release)

	var successes int
	for range 3 {
		if <-results == nil {
			successes++
		}
	}
	require.Equal(t, 1, successes)
}

func TestPayloadAttestationServiceAllowsConcurrentValidationForDifferentValidators(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}

	blockingForkchoice := &blockingPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan struct{}, 8),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = blockingForkchoice
	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := range 8 {
		wg.Go(func() {
			msg := newTestPayloadAttestationMessage(100, uint64(i), blockRoot)
			results <- service.ProcessMessage(context.Background(), nil, msg)
		})
	}

	for range 8 {
		select {
		case <-blockingForkchoice.started:
		case <-time.After(time.Second):
			close(blockingForkchoice.release)
			wg.Wait()
			require.FailNow(t, "validation was throttled")
		}
	}
	close(blockingForkchoice.release)
	wg.Wait()
	close(results)
	for err := range results {
		require.NoError(t, err)
	}
	require.Equal(t, int32(8), blockingForkchoice.max.Load())
}

func TestPayloadAttestationServiceAllowsConcurrentValidationForSameValidator(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}

	blockingForkchoice := &blockingPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan struct{}, 2),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = blockingForkchoice
	results := make(chan error, 2)
	for range 2 {
		go func() {
			results <- service.ProcessMessage(context.Background(), nil, newTestPayloadAttestationMessage(100, 42, blockRoot))
		}()
	}

	<-blockingForkchoice.started
	select {
	case <-blockingForkchoice.started:
	case <-time.After(time.Second):
		close(blockingForkchoice.release)
		t.Fatal("second candidate did not reach validation")
	}
	close(blockingForkchoice.release)

	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.Equal(t, int32(2), blockingForkchoice.max.Load())
}

func TestPayloadAttestationServiceRetriesAfterInvalidDuplicate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}

	retryForkchoice := &retryPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		firstStarted:      make(chan struct{}),
		releaseFirst:      make(chan struct{}),
	}
	service.forkchoiceStore = retryForkchoice
	firstResult := make(chan error, 1)
	go func() {
		firstResult <- service.ProcessMessage(context.Background(), nil, newTestPayloadAttestationMessage(100, 42, blockRoot))
	}()
	<-retryForkchoice.firstStarted

	secondResult := make(chan error, 1)
	go func() {
		second := newTestPayloadAttestationMessage(100, 42, blockRoot)
		second.Signature[0] = 1
		secondResult <- service.ProcessMessage(context.Background(), nil, second)
	}()

	require.Eventually(t, func() bool { return retryForkchoice.calls.Load() == 2 }, time.Second, time.Millisecond)
	close(retryForkchoice.releaseFirst)

	require.ErrorContains(t, <-firstResult, "invalid signature")
	require.NoError(t, <-secondResult)
	require.Equal(t, int32(2), retryForkchoice.calls.Load())
}

func TestPayloadAttestationServiceIgnoresCanceledDuplicateWaiter(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	blockingForkchoice := &blockingPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		started:           make(chan struct{}, 1),
		release:           make(chan struct{}),
	}
	service.forkchoiceStore = blockingForkchoice
	firstResult := make(chan error, 1)
	go func() {
		firstResult <- service.ProcessMessage(context.Background(), nil, newTestPayloadAttestationMessage(100, 42, blockRoot))
	}()
	<-blockingForkchoice.started

	waiterCtx, cancel := context.WithCancel(context.Background())
	cancel()
	err := service.ProcessMessage(waiterCtx, nil, newTestPayloadAttestationMessage(100, 42, blockRoot))
	require.ErrorIs(t, err, ErrIgnore)

	close(blockingForkchoice.release)
	require.NoError(t, <-firstResult)
}

func newTestPayloadAttestationMessage(slot uint64, validatorIndex uint64, blockRoot common.Hash) *cltypes.PayloadAttestationMessage {
	return &cltypes.PayloadAttestationMessage{
		ValidatorIndex: validatorIndex,
		Data: &cltypes.PayloadAttestationData{
			BeaconBlockRoot:   blockRoot,
			Slot:              slot,
			PayloadPresent:    true,
			BlobDataAvailable: true,
		},
		Signature: common.Bytes96{},
	}
}

func mustPendingPayloadAttestationKey(
	t *testing.T,
	blockRoot common.Hash,
	msg *cltypes.PayloadAttestationMessage,
) pendingPayloadAttestationKey {
	t.Helper()
	key, err := pendingPayloadAttestationKeyFor(blockRoot, msg)
	require.NoError(t, err)
	return key
}

func TestPayloadAttestationServiceNilMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	// Test nil message
	err := service.ProcessMessage(context.Background(), nil, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil payload attestation message")

	// Test message with nil data
	err = service.ProcessMessage(context.Background(), nil, &cltypes.PayloadAttestationMessage{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil payload attestation message")
}

func TestPayloadAttestationEventVersionFollowsTheFork(t *testing.T) {
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetEpochAtSlot(uint64(100)).Return(uint64(3))
	clock.EXPECT().StateVersionByEpoch(uint64(3)).Return(clparams.IzarVersion)
	seenCache, err := lru.New[seenPayloadAttestationKey, struct{}]("seen_payload_attestations", seenPayloadAttestationCacheSize)
	require.NoError(t, err)
	emitter := beaconevents.NewEventEmitter()
	service := &payloadAttestationService{ethClock: clock, seenAttestationsCache: seenCache, emitters: emitter}
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	msg := newTestPayloadAttestationMessage(100, 7, common.Hash{1})

	service.commitPayloadAttestation(seenPayloadAttestationKey{slot: 100, validatorIndex: 7}, msg)
	require.Equal(t, &beaconevents.VersionedPayloadAttestationMessage{Version: "izar", Data: msg}, (<-events).Data)
}

func TestPayloadAttestationServiceRejectsPreGloasSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GenesisTime().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetSlotTime(gomock.Any()).DoAndReturn(func(slot uint64) time.Time {
		return time.Unix(int64(slot*12), 0)
	}).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(uint64(63)).Return(uint64(1)).AnyTimes()
	clock.EXPECT().StateVersionByEpoch(uint64(1)).Return(clparams.FuluVersion).AnyTimes()
	service.ethClock = clock
	service.now = func() time.Time { return time.Unix(63*12+6, 0) }

	err := service.ProcessMessage(context.Background(), nil, newTestPayloadAttestationMessage(63, 1, common.Hash{1}))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "pre-Gloas")
}

func TestPayloadAttestationServiceSlotMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	service.now = func() time.Time { return time.Unix(100*12, 0).Add(-maximumGossipClockDisparity - time.Millisecond) }

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "not current slot")
}

func TestPayloadAttestationServiceRejectsTooEarlyNextSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)
	service.now = func() time.Time { return time.Unix(100*12, 0).Add(-maximumGossipClockDisparity - time.Millisecond) }

	err := service.ProcessMessage(context.Background(), nil, newTestPayloadAttestationMessage(100, 1, common.HexToHash("0x1234")))
	require.ErrorIs(t, err, ErrIgnore)
	require.NotErrorIs(t, err, ErrAttestationQueued)
}

func TestPayloadAttestationSlotCurrentBoundaries(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)
	slotStart := service.ethClock.GetSlotTime(100)
	nextSlotStart := service.ethClock.GetSlotTime(101)
	for _, tc := range []struct {
		name string
		now  time.Time
		slot uint64
		want bool
	}{
		{name: "too early next slot", now: slotStart.Add(-maximumGossipClockDisparity - time.Millisecond), slot: 100, want: false},
		{name: "exact lower boundary", now: slotStart.Add(-maximumGossipClockDisparity), slot: 100, want: true},
		{name: "current slot interior", now: slotStart.Add(6 * time.Second), slot: 100, want: true},
		{name: "exact upper boundary", now: nextSlotStart.Add(maximumGossipClockDisparity), slot: 100, want: true},
		{name: "too late previous slot", now: nextSlotStart.Add(maximumGossipClockDisparity + time.Millisecond), slot: 100, want: false},
		{name: "slot time overflow", now: slotStart, slot: uint64(math.MaxInt64/12) + 1, want: false},
		{name: "maximum slot", now: slotStart, slot: math.MaxUint64, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPayloadAttestationSlotCurrent(service.ethClock, tc.now, tc.slot))
		})
	}
}

func TestPayloadAttestationServiceDuplicateValidator(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, blockRoot)

	// Add block header to forkchoice
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 100,
	}

	// First call should succeed
	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)

	// Second call with same (slot, validatorIndex) should be ignored
	err = service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "already seen payload attestation")
}

func TestPayloadAttestationServiceGossipQueuesUntilBlockArrives(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAttestationQueued)
	require.Equal(t, int32(1), service.pending.count.Load())

	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.pending.processPending(context.Background())

	require.Zero(t, service.pending.count.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 1}))
}

func TestPayloadAttestationServiceGossipPendingDeduplicates(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrAttestationQueued)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrAttestationQueued)
	require.Equal(t, int32(1), service.pending.count.Load())

	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.pending.processPending(t.Context())

	require.Zero(t, service.pending.count.Load())
	require.Equal(t, int32(1), consumeOnce.calls.Load())
}

func TestPayloadAttestationServiceGossipPendingCapacity(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)
	service.pending.capacity = 1
	queuedRoot := common.HexToHash("0x1111")
	require.NoError(t, service.queuePendingAttestation(queuedRoot, newTestPayloadAttestationMessage(100, 1, queuedRoot)))
	require.Equal(t, int32(1), service.pending.count.Load())
	blockRoot := common.HexToHash("0xffff")
	msg := newTestPayloadAttestationMessage(100, 999, blockRoot)

	output := captureServiceLogs(t)
	err := service.ProcessMessage(t.Context(), nil, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorIs(t, err, ErrAttestationCapacity)
	require.ErrorIs(t, err, errPendingJobQueueFull)
	require.NotErrorIs(t, err, ErrAttestationQueued)
	require.NotContains(t, output.String(), "Queued payload attestation for later processing")
	require.Equal(t, int32(1), service.pending.count.Load())
	_, exists := service.pending.jobs.Load(mustPendingPayloadAttestationKey(t, blockRoot, msg))
	require.False(t, exists)
}

func TestPayloadAttestationServiceGossipPendingDropsAfterCurrentSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrAttestationQueued)
	require.Equal(t, int32(1), service.pending.count.Load())

	service.now = func() time.Time { return time.Unix(101*12, 0).Add(maximumGossipClockDisparity + time.Millisecond) }
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.pending.processPending(t.Context())

	require.Zero(t, service.pending.count.Load())
	require.Zero(t, consumeOnce.calls.Load())
	require.False(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 1}))
}

func TestPayloadAttestationServicePendingQueueKeepsDistinctSameValidatorBlock(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	first := newTestPayloadAttestationMessage(100, 1, blockRoot)
	second := newTestPayloadAttestationMessage(100, 1, blockRoot)
	second.Signature[0] = 1

	require.NoError(t, service.queuePendingAttestation(blockRoot, first))
	require.NoError(t, service.queuePendingAttestation(blockRoot, first))
	require.NoError(t, service.queuePendingAttestation(blockRoot, second))

	require.Equal(t, int32(2), service.pending.count.Load())
	_, firstExists := service.pending.jobs.Load(mustPendingPayloadAttestationKey(t, blockRoot, first))
	require.True(t, firstExists)
	_, secondExists := service.pending.jobs.Load(mustPendingPayloadAttestationKey(t, blockRoot, second))
	require.True(t, secondExists)
}

func TestPayloadAttestationServiceReferencedBlockSlotMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 99,
	}

	err := service.ProcessMessage(context.Background(), nil, msg)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "does not match referenced block slot")
	require.False(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 1}))
}

func TestPayloadAttestationServiceSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, blockRoot)

	// Add block header to forkchoice
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 100,
	}

	// Process should succeed
	err := service.ProcessMessage(context.Background(), nil, msg)
	require.NoError(t, err)

	// Verify attestation was marked as seen
	seenKey := seenPayloadAttestationKey{
		slot:           100,
		validatorIndex: 42,
	}
	require.True(t, service.seenAttestationsCache.Contains(seenKey))
	pooled, ok := service.epbsPool.PayloadAttestations.Get(pool.PayloadAttestationKey{Slot: 100, ValidatorIndex: 42})
	require.True(t, ok)
	require.Same(t, msg, pooled)
}

func TestPayloadAttestationServiceRESTCommitsOnlyAfterPublish(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	require.Error(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return errors.New("publish failed") }))
	require.False(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
	_, ok := service.epbsPool.PayloadAttestations.Get(pool.PayloadAttestationKey{Slot: 100, ValidatorIndex: 42})
	require.False(t, ok)
	require.NoError(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return nil }))
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

type consumeOncePayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	calls atomic.Int32
}

type coordinatedPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
	calls        atomic.Int32
	firstStarted chan struct{}
	releaseFirst chan struct{}
	firstErr     error
}

func (f *coordinatedPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	if f.calls.Add(1) == 1 {
		close(f.firstStarted)
		<-f.releaseFirst
		return f.firstErr
	}
	return nil
}

func (f *consumeOncePayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	if f.calls.Add(1) == 1 {
		return nil
	}
	return forkchoice.ErrIgnore
}

func TestPayloadAttestationServiceRESTRetriesPublishWithoutRevalidating(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	require.Error(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return errors.New("publish failed") }))
	require.NoError(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return nil }))
	require.Equal(t, int32(1), consumeOnce.calls.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServiceP2PSatisfiesPendingRESTPublish(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	require.Error(t, service.ProcessRESTMessage(t.Context(), msg, func() error { return errors.New("publish failed") }))
	require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
	require.Equal(t, int32(1), consumeOnce.calls.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServiceMismatchedP2PValidatesBehindPendingREST(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	restMsg := newTestPayloadAttestationMessage(100, 42, root)
	p2pMsg := newTestPayloadAttestationMessage(100, 42, root)
	p2pMsg.Signature[0] = 1
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	require.Error(t, service.ProcessRESTMessage(t.Context(), restMsg, func() error { return errors.New("publish failed") }))
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, p2pMsg), ErrAttestationRetryable)
	require.Equal(t, int32(2), consumeOnce.calls.Load())
}

func TestPayloadAttestationServiceExactP2PJoinsRESTValidationBeforePublishFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	coordinated := &coordinatedPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		firstStarted:      make(chan struct{}),
		releaseFirst:      make(chan struct{}),
	}
	service.forkchoiceStore = coordinated
	restResult := make(chan error, 1)
	go func() {
		restResult <- service.ProcessRESTMessage(t.Context(), msg, func() error { return errors.New("publish failed") })
	}()
	<-coordinated.firstStarted
	p2pResult := make(chan error, 1)
	go func() { p2pResult <- service.ProcessMessage(t.Context(), nil, msg) }()
	waitForValidatedRESTCoordinatorRefs(t, service, seenPayloadAttestationKey{100, 42}, 2)
	close(coordinated.releaseFirst)
	require.Error(t, <-restResult)
	require.NoError(t, <-p2pResult)
	require.Equal(t, int32(1), coordinated.calls.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServiceP2PValidatesAfterRESTValidationFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	coordinated := &coordinatedPayloadAttestationForkchoice{
		ForkChoiceStorage: fcu,
		firstStarted:      make(chan struct{}),
		releaseFirst:      make(chan struct{}),
		firstErr:          errors.New("invalid signature"),
	}
	service.forkchoiceStore = coordinated
	restResult := make(chan error, 1)
	var publishCalled atomic.Bool
	go func() {
		restResult <- service.ProcessRESTMessage(t.Context(), msg, func() error {
			publishCalled.Store(true)
			return nil
		})
	}()
	<-coordinated.firstStarted
	p2pResult := make(chan error, 1)
	go func() { p2pResult <- service.ProcessMessage(t.Context(), nil, msg) }()
	waitForValidatedRESTCoordinatorRefs(t, service, seenPayloadAttestationKey{100, 42}, 2)
	close(coordinated.releaseFirst)
	require.Error(t, <-restResult)
	require.NoError(t, <-p2pResult)
	require.Equal(t, int32(2), coordinated.calls.Load())
	require.False(t, publishCalled.Load())
}

func waitForValidatedRESTCoordinatorRefs(t *testing.T, service *payloadAttestationService, key seenPayloadAttestationKey, refs int) {
	t.Helper()
	require.Eventually(t, func() bool {
		service.validatedRESTMu.Lock()
		defer service.validatedRESTMu.Unlock()
		entry := service.validatedREST[key]
		return entry != nil && entry.refs == refs
	}, time.Second, time.Millisecond)
}

func TestPayloadAttestationServiceRESTPendingRejectsDifferentIdentity(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	first := newTestPayloadAttestationMessage(100, 42, root)
	second := newTestPayloadAttestationMessage(100, 42, root)
	second.Signature[0] = 1
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	require.Error(t, service.ProcessRESTMessage(t.Context(), first, func() error { return errors.New("publish failed") }))
	err := service.ProcessRESTMessage(t.Context(), second, func() error { t.Fatal("different identity published"); return nil })
	require.ErrorIs(t, err, ErrAttestationConflict)
}

func TestPayloadAttestationServiceConcurrentRESTRetryCoalescesValidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	consumeOnce := &consumeOncePayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	service.forkchoiceStore = consumeOnce
	firstPublishing := make(chan struct{})
	releaseFirst := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		results <- service.ProcessRESTMessage(t.Context(), msg, func() error {
			close(firstPublishing)
			<-releaseFirst
			return errors.New("publish failed")
		})
	}()
	<-firstPublishing
	go func() {
		results <- service.ProcessRESTMessage(t.Context(), msg, func() error { return nil })
	}()
	close(releaseFirst)

	firstErr, secondErr := <-results, <-results
	require.True(t, (firstErr == nil) != (secondErr == nil))
	require.Equal(t, int32(1), consumeOnce.calls.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestValidatedRESTPayloadAttestationCoordinatorExpiresAndBoundsEntries(t *testing.T) {
	service := &payloadAttestationService{validatedREST: make(map[seenPayloadAttestationKey]*validatedRESTPayloadAttestation)}
	service.validatedREST[seenPayloadAttestationKey{1, 1}] = &validatedRESTPayloadAttestation{
		creationTime: time.Now().Add(-pendingPayloadAttestationExpiry - time.Second),
	}
	entry, err := service.acquireValidatedRESTAttestation(seenPayloadAttestationKey{2, 2}, common.Hash{2})
	require.NoError(t, err)
	require.Len(t, service.validatedREST, 1)
	service.releaseValidatedRESTAttestation(seenPayloadAttestationKey{2, 2}, entry, true)
	for i := range maxPendingAttestations - 1 {
		service.validatedREST[seenPayloadAttestationKey{slot: uint64(i + 3), validatorIndex: uint64(i + 3)}] = &validatedRESTPayloadAttestation{creationTime: time.Now()}
	}
	_, err = service.acquireValidatedRESTAttestation(seenPayloadAttestationKey{9999, 9999}, common.Hash{9})
	require.ErrorIs(t, err, ErrAttestationCapacity)
}

func TestPayloadAttestationServiceDifferentValidatorsSameBlock(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg1 := newTestPayloadAttestationMessage(100, 1, blockRoot)
	msg2 := newTestPayloadAttestationMessage(100, 2, blockRoot)

	// Add block header to forkchoice
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 100,
	}

	// Both should be processed (different validators)
	err := service.ProcessMessage(context.Background(), nil, msg1)
	require.NoError(t, err)

	err = service.ProcessMessage(context.Background(), nil, msg2)
	require.NoError(t, err)

	// Verify both are marked as seen
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 1}))
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 2}))
}

func TestPayloadAttestationServicePendingExpiry(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	// Add expired job directly
	key := mustPendingPayloadAttestationKey(t, blockRoot, msg)
	storePendingJob(t, service.pending, key, msg, time.Now().Add(-(pendingPayloadAttestationExpiry + time.Second)))

	// Process pending - should remove expired
	service.pending.processPending(context.Background())

	require.Equal(t, int32(0), service.pending.count.Load())
	_, exists := service.pending.jobs.Load(key)
	require.False(t, exists)
}

func TestPayloadAttestationServicePendingSlotMismatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 1, blockRoot)

	// Add pending job
	key := mustPendingPayloadAttestationKey(t, blockRoot, msg)
	storePendingJob(t, service.pending, key, msg, time.Now())

	service.now = func() time.Time { return time.Unix(101*12, 0).Add(maximumGossipClockDisparity + time.Millisecond) }
	output := captureServiceLogs(t)

	// Process pending - should remove due to slot mismatch
	service.pending.processPending(context.Background())

	require.Equal(t, int32(0), service.pending.count.Load())
	_, exists := service.pending.jobs.Load(key)
	require.False(t, exists)
	require.Contains(t, output.String(), "Pending payload attestation slot mismatch")
}

func TestPayloadAttestationServicePendingProcessing(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, blockRoot)

	// Add pending job
	key := mustPendingPayloadAttestationKey(t, blockRoot, msg)
	storePendingJob(t, service.pending, key, msg, time.Now())

	// First process: slot ok, but block not available
	service.pending.processPending(context.Background())
	require.Equal(t, int32(1), service.pending.count.Load()) // Still pending

	// Now add block header
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 100,
	}

	// Second process: slot ok, block available -> should process
	service.pending.processPending(context.Background())

	require.Equal(t, int32(0), service.pending.count.Load())
	_, exists := service.pending.jobs.Load(key)
	require.False(t, exists)

	// Attestation should be marked as seen
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServiceMultiplePendingForSameBlock(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, fcu, _ := setupPayloadAttestationService(t, ctrl)

	blockRoot := common.HexToHash("0x1234")

	// Create two different attestations for the same block (different validators)
	msg1 := newTestPayloadAttestationMessage(100, 1, blockRoot)
	msg2 := newTestPayloadAttestationMessage(100, 2, blockRoot)

	// Add both as pending
	storePendingJob(t, service.pending, mustPendingPayloadAttestationKey(t, blockRoot, msg1), msg1, time.Now())
	storePendingJob(t, service.pending, mustPendingPayloadAttestationKey(t, blockRoot, msg2), msg2, time.Now())

	// Add block header
	fcu.Headers[blockRoot] = &cltypes.BeaconBlockHeader{
		Slot: 100,
	}

	// Process - both should be processed
	service.pending.processPending(context.Background())

	require.Equal(t, int32(0), service.pending.count.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 1}))
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 2}))
}

func TestPayloadAttestationServiceRetainsPendingRetryableValidation(t *testing.T) {
	for _, firstErr := range []error{forkchoice.ErrIgnore, context.Canceled} {
		t.Run(firstErr.Error(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			service, fcu, _ := setupPayloadAttestationService(t, ctrl)
			root := common.HexToHash("0x1234")
			msg := newTestPayloadAttestationMessage(100, 42, root)
			fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
			service.forkchoiceStore = &retryablePayloadAttestationForkchoice{ForkChoiceStorage: fcu, first: firstErr}
			require.NoError(t, service.queuePendingAttestation(root, msg))
			service.pending.processPending(t.Context())
			require.Equal(t, int32(1), service.pending.count.Load())
			service.pending.processPending(t.Context())
			require.Zero(t, service.pending.count.Load())
		})
	}
}

type notCurrentSlotPayloadAttestationForkchoice struct {
	forkchoice.ForkChoiceStorage
}

func (notCurrentSlotPayloadAttestationForkchoice) OnGossipPayloadAttestationMessage(context.Context, *cltypes.PayloadAttestationMessage, forkchoice.PayloadAttestationSignatureVerifier) error {
	return forkchoice.ErrPayloadAttestationNotCurrentSlot
}

func TestPayloadAttestationServiceAcceptsGossipNotCountedByForkChoice(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.forkchoiceStore = notCurrentSlotPayloadAttestationForkchoice{ForkChoiceStorage: fcu}

	require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
	_, pooled := service.epbsPool.PayloadAttestations.Get(pool.PayloadAttestationKey{Slot: 100, ValidatorIndex: 42})
	require.True(t, pooled)
}

func TestPayloadAttestationServicePublishesRESTMessageNotCountedByForkChoice(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.forkchoiceStore = notCurrentSlotPayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	published := false

	require.NoError(t, service.ProcessRESTMessage(t.Context(), msg, func() error {
		published = true
		return nil
	}))

	require.True(t, published)
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServiceCompletesPendingMessageNotCountedByForkChoice(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	root := common.HexToHash("0x1234")
	msg := newTestPayloadAttestationMessage(100, 42, root)
	fcu.Headers[root] = &cltypes.BeaconBlockHeader{Slot: 100}
	service.forkchoiceStore = notCurrentSlotPayloadAttestationForkchoice{ForkChoiceStorage: fcu}
	require.NoError(t, service.queuePendingAttestation(root, msg))

	service.pending.processPending(t.Context())

	require.Zero(t, service.pending.count.Load())
	require.True(t, service.seenAttestationsCache.Contains(seenPayloadAttestationKey{100, 42}))
}

func TestPayloadAttestationServicePendingQueueCap(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	// Fill the queue to the cap
	service.pending.count.Store(maxPendingAttestations)

	blockRoot := common.HexToHash("0xffff")
	msg := newTestPayloadAttestationMessage(100, 999, blockRoot)

	require.ErrorIs(t, service.queuePendingAttestation(blockRoot, msg), errPendingJobQueueFull)

	// Should still be at cap — new item was rejected
	require.Equal(t, int32(maxPendingAttestations), service.pending.count.Load())
	key := mustPendingPayloadAttestationKey(t, blockRoot, msg)
	_, exists := service.pending.jobs.Load(key)
	require.False(t, exists)
}

func TestPayloadAttestationServicePendingQueueCapConcurrent(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	// Start near cap so only a few slots remain
	service.pending.count.Store(maxPendingAttestations - 5)

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			blockRoot := common.Hash{byte(i), byte(i >> 8)}
			msg := newTestPayloadAttestationMessage(100, uint64(10000+i), blockRoot)
			_ = service.queuePendingAttestation(blockRoot, msg)
		})
	}
	wg.Wait()

	require.Equal(t, int32(maxPendingAttestations), service.pending.count.Load())
	stored := 0
	service.pending.jobs.Range(func(_, _ any) bool {
		stored++
		return true
	})
	require.Equal(t, 5, stored)
}

func TestPayloadAttestationServiceNames(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	names := service.Names()
	require.Len(t, names, 1)
	require.Equal(t, "payload_attestation_message", names[0])
}

func TestPayloadAttestationServiceDecodeGossipMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	// Create a valid message and encode it
	original := newTestPayloadAttestationMessage(100, 42, common.HexToHash("0x1234"))
	encoded, err := original.EncodeSSZ(nil)
	require.NoError(t, err)

	// Decode it
	decoded, err := service.DecodeGossipMessage("peer123", encoded, clparams.GloasVersion)
	require.NoError(t, err)
	require.NotNil(t, decoded)
	require.Equal(t, original.ValidatorIndex, decoded.ValidatorIndex)
	require.Equal(t, original.Data.Slot, decoded.Data.Slot)
	require.Equal(t, original.Data.BeaconBlockRoot, decoded.Data.BeaconBlockRoot)
	require.Equal(t, original.Data.PayloadPresent, decoded.Data.PayloadPresent)
	require.Equal(t, original.Data.BlobDataAvailable, decoded.Data.BlobDataAvailable)
}

func TestPayloadAttestationServiceDecodeGossipMessageInvalid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	service, _, _ := setupPayloadAttestationService(t, ctrl)

	// Try to decode invalid data
	_, err := service.DecodeGossipMessage("peer123", []byte{0x00, 0x01, 0x02}, clparams.GloasVersion)
	require.Error(t, err)
}

func TestPayloadAttestationServiceDecodeGossipMessageStrict(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, _, _ := setupPayloadAttestationService(t, ctrl)
	encoded, err := newTestPayloadAttestationMessage(100, 42, common.Hash{1}).EncodeSSZ(nil)
	require.NoError(t, err)

	_, err = service.DecodeGossipMessage("peer123", append(encoded, 0), clparams.GloasVersion)
	require.Error(t, err)

	nonCanonicalBool := append([]byte(nil), encoded...)
	const payloadPresentOffset = 8 + 32 + 8
	nonCanonicalBool[payloadPresentOffset] = 2
	_, err = service.DecodeGossipMessage("peer123", nonCanonicalBool, clparams.GloasVersion)
	require.Error(t, err)
}

func TestPayloadAttestationServiceRejectsInvalidBlock(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	fcu.InvalidBlocks = map[common.Hash]struct{}{blockRoot: {}}

	err := service.ProcessMessage(t.Context(), nil, newTestPayloadAttestationMessage(100, 1, blockRoot))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	err = service.ProcessRESTMessage(t.Context(), newTestPayloadAttestationMessage(100, 2, blockRoot), func() error { return nil })
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrIgnore)
	require.Zero(t, service.pending.count.Load())
}

func TestPayloadAttestationServiceDropsPendingAttestationWhenBlockIsInvalid(t *testing.T) {
	ctrl := gomock.NewController(t)
	service, fcu, _ := setupPayloadAttestationService(t, ctrl)
	blockRoot := common.HexToHash("0x1234")
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newTestPayloadAttestationMessage(100, 1, blockRoot)), ErrAttestationQueued)
	require.Equal(t, int32(1), service.pending.count.Load())

	fcu.InvalidBlocks = map[common.Hash]struct{}{blockRoot: {}}
	service.pending.processPending(t.Context())

	require.Zero(t, service.pending.count.Load())
}
