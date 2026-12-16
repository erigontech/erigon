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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/ssz"
)

type blsToExecutionChangeTestContext struct {
	gomockCtrl     *gomock.Controller
	operationsPool *pool.OperationsPool
	emitters       *beaconevents.EventEmitter
	syncedData     *synced_data.SyncedDataManager
	beaconCfg      *clparams.BeaconChainConfig

	service   BLSToExecutionChangeService
	mockFuncs *mockFuncs
}

func setupBLSToExecutionChangeTest(t *testing.T) (*blsToExecutionChangeTestContext, *state.CachingBeaconState) {
	t.Helper()

	gomockCtrl := gomock.NewController(t)
	t.Cleanup(gomockCtrl.Finish)
	clock := eth_clock.NewMockEthereumClock(gomockCtrl)
	clock.EXPECT().GetCurrentEpoch().Return(clparams.MainnetBeaconConfig.CapellaForkEpoch).AnyTimes()

	operationsPool := &pool.OperationsPool{
		BLSToExecutionChangesPool: pool.NewOperationPool[common.Bytes96, *cltypes.SignedBLSToExecutionChange](10, "blsToExecutionChangesPool"),
	}
	emitters := beaconevents.NewEventEmitter()
	_, st, _ := tests.GetCapellaRandom()

	syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, syncedData.OnHeadState(st))

	verifierCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	batchSignatureVerifier := NewBatchSignatureVerifier(verifierCtx, nil)
	go batchSignatureVerifier.Start()

	mockFuncs := &mockFuncs{
		ctrl: gomockCtrl,
	}

	prevComputeSigningRoot := computeSigningRoot
	prevBlsVerifyMultipleSignatures := blsVerifyMultipleSignatures
	computeSigningRoot = mockFuncs.ComputeSigningRoot
	blsVerifyMultipleSignatures = withoutDecompressed(mockFuncs.BlsVerifyMultipleSignatures)
	t.Cleanup(func() {
		computeSigningRoot = prevComputeSigningRoot
		blsVerifyMultipleSignatures = prevBlsVerifyMultipleSignatures
	})

	return &blsToExecutionChangeTestContext{
		gomockCtrl:     gomockCtrl,
		operationsPool: operationsPool,
		emitters:       emitters,
		syncedData:     syncedData,
		beaconCfg:      &clparams.MainnetBeaconConfig,
		service:        NewBLSToExecutionChangeService(*operationsPool, emitters, syncedData, &clparams.MainnetBeaconConfig, clock, batchSignatureVerifier),
		mockFuncs:      mockFuncs,
	}, st
}

func newSignedBLSToExecutionChangeForGossip(validatorIndex uint64) *SignedBLSToExecutionChangeForGossip {
	return &SignedBLSToExecutionChangeForGossip{
		SignedBLSToExecutionChange: &cltypes.SignedBLSToExecutionChange{
			Message: &cltypes.BLSToExecutionChange{
				ValidatorIndex: validatorIndex,
				From:           common.Bytes48{1, 2, 3, 4, 5, 6},
				To:             common.Address{3, 2, 1},
			},
			Signature: [96]byte{1, 2, 3},
		},
		ImmediateVerification: true,
	}
}

func syncHeadState(t *testing.T, syncedData *synced_data.SyncedDataManager, st *state.CachingBeaconState) {
	t.Helper()
	require.NoError(t, syncedData.OnHeadState(st))
}

func matchingWithdrawalCredentials(cfg *clparams.BeaconChainConfig, from common.Bytes48) common.Hash {
	hashedFrom := crypto.Sha256(from[:])
	wc := common.Hash{byte(cfg.BLSWithdrawalPrefixByte)}
	copy(wc[1:], hashedFrom[1:])
	return wc
}

func TestBlsToExecutionChangeProcessMessage(t *testing.T) {
	const validatorIndex = uint64(1)

	tests := []struct {
		name          string
		prepare       func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip)
		wantErr       error
		wantErrString string
		wantInPool    bool
	}{
		{
			name: "gossip signature already exists in pool",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, _ *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				msg.ImmediateVerification = false
				testCtx.operationsPool.BLSToExecutionChangesPool.Insert(msg.SignedBLSToExecutionChange.Signature, msg.SignedBLSToExecutionChange)
			},
			wantErr:    ErrIgnore,
			wantInPool: true,
		},
		{
			name: "immediate verification checks a signature already in pool",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				testCtx.operationsPool.BLSToExecutionChangesPool.Insert(msg.SignedBLSToExecutionChange.Signature, msg.SignedBLSToExecutionChange)
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
				syncHeadState(t, testCtx.syncedData, st)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(1)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(2)
			},
			wantErr:    ErrInvalidBlsSignature,
			wantInPool: true,
		},
		{
			name: "gossip ignores a pre-Capella head",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, _ *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				msg.ImmediateVerification = false
				_, bellatrixState, _ := tests.GetBellatrixRandom()
				syncHeadState(t, testCtx.syncedData, bellatrixState)
			},
			wantErr: ErrIgnore,
		},
		{
			name: "unable to retrieve validator",
			prepare: func(t *testing.T, _ *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				msg.SignedBLSToExecutionChange.Message.ValidatorIndex = uint64(st.ValidatorLength())
			},
			wantErrString: "unable to retrieve validator: invalid validator index",
		},
		{
			name: "invalid withdrawal credentials prefix",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				wc := matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From)
				wc[0] = byte(testCtx.beaconCfg.ETH1AddressWithdrawalPrefixByte)
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), wc)
				syncHeadState(t, testCtx.syncedData, st)
			},
			wantErrString: "invalid withdrawal credentials prefix",
		},
		{
			name: "hashed from is not equal to withdrawal credentials",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, _ *SignedBLSToExecutionChangeForGossip) {
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), common.Hash{byte(testCtx.beaconCfg.BLSWithdrawalPrefixByte)})
				syncHeadState(t, testCtx.syncedData, st)
			},
			wantErrString: "invalid withdrawal credentials hash",
		},
		{
			name: "invalid bls signature",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
				syncHeadState(t, testCtx.syncedData, st)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(1)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil).Times(2)
			},
			wantErr: ErrInvalidBlsSignature,
		},
		{
			name: "success",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
				syncHeadState(t, testCtx.syncedData, st)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(1)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
			},
			wantInPool: true,
		},
		{
			name: "immediate verification ignores a change for a seen validator without a stored identity",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				testCtx.service.(*blsToExecutionChangeService).seen.claim(validatorIndex)
				st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
				syncHeadState(t, testCtx.syncedData, st)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(1)
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)
			},
			wantErr: ErrIgnore,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testCtx, st := setupBLSToExecutionChangeTest(t)
			msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)

			tt.prepare(t, testCtx, st, msg)

			err := testCtx.service.ProcessMessage(context.Background(), nil, msg)
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
			case tt.wantErrString != "":
				require.ErrorContains(t, err, tt.wantErrString)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantInPool, testCtx.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature))
			require.True(t, testCtx.gomockCtrl.Satisfied())
		})
	}
}

func TestBlsToExecutionChangeIgnoresSeenValidatorAfterPoolPrune(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"ComputeSigningRoot",
		msg.SignedBLSToExecutionChange.Message,
		gomock.Any(),
	).Return([32]byte{}, nil).Times(1)
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"BlsVerifyMultipleSignatures",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Return(true, nil).Times(1)

	require.NoError(t, testCtx.service.ProcessMessage(context.Background(), nil, msg))
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.DeleteIfExist(msg.SignedBLSToExecutionChange.Signature))
	credentials := matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From)
	credentials[0] = byte(testCtx.beaconCfg.ETH1AddressWithdrawalPrefixByte)
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), credentials)
	syncHeadState(t, testCtx.syncedData, st)

	require.ErrorContains(t, testCtx.service.ProcessMessage(context.Background(), nil, msg), "invalid withdrawal credentials prefix")

	gossipMsg := *msg
	gossipMsg.ImmediateVerification = false
	require.ErrorIs(t, testCtx.service.ProcessMessage(context.Background(), nil, &gossipMsg), ErrIgnore)
	require.True(t, testCtx.gomockCtrl.Satisfied())
}

func TestBlsToExecutionChangeStoresSeenValidatorAfterPoolEviction(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	different := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	different.SignedBLSToExecutionChange.Message.To = common.Address{9}
	different.SignedBLSToExecutionChange.Signature[0] = 9
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"ComputeSigningRoot",
		msg.SignedBLSToExecutionChange.Message,
		gomock.Any(),
	).Return([32]byte{}, nil).Times(2)
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"ComputeSigningRoot",
		different.SignedBLSToExecutionChange.Message,
		gomock.Any(),
	).Return([32]byte{}, nil).Times(1)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, msg))
	for i := range uint64(10) {
		key := common.Bytes96{byte(i + 10)}
		testCtx.operationsPool.BLSToExecutionChangesPool.Insert(key, &cltypes.SignedBLSToExecutionChange{Signature: key})
	}
	require.False(t, testCtx.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature))

	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, different), ErrIgnore)
	require.False(t, testCtx.operationsPool.BLSToExecutionChangesPool.Has(different.SignedBLSToExecutionChange.Signature))

	require.NoError(t, service.ProcessMessage(context.Background(), nil, msg))
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature))

	gossipMsg := *msg
	gossipMsg.ImmediateVerification = false
	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, &gossipMsg), ErrIgnore)
}

func TestBlsToExecutionChangeIgnoresVerifiedChangeThePoolSkips(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
	syncHeadState(t, testCtx.syncedData, st)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(1)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(1)

	// The pool dropped the change but still remembers its signature.
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.Insert(msg.SignedBLSToExecutionChange.Signature, msg.SignedBLSToExecutionChange))
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.DeleteIfExist(msg.SignedBLSToExecutionChange.Signature))

	require.ErrorIs(t, testCtx.service.ProcessMessage(context.Background(), nil, msg), ErrIgnore)
	require.False(t, testCtx.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature))
	require.True(t, testCtx.gomockCtrl.Satisfied())
}

func TestBlsToExecutionChangeGossipNotAcceptedBeforeSignatureVerification(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	msg.ImmediateVerification = false
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"ComputeSigningRoot",
		msg.SignedBLSToExecutionChange.Message,
		gomock.Any(),
	).Return([32]byte{}, nil).Times(1)
	testCtx.gomockCtrl.RecordCall(
		testCtx.mockFuncs,
		"BlsVerifyMultipleSignatures",
		gomock.Any(),
		gomock.Any(),
		gomock.Any(),
	).Return(false, nil).AnyTimes()

	err := testCtx.service.ProcessMessage(context.Background(), nil, msg)
	require.ErrorIs(t, err, ErrInvalidBlsSignature)
}

func TestBlsToExecutionChangeStoresOneVerifiedChangePerValidator(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	from := newSignedBLSToExecutionChangeForGossip(validatorIndex).SignedBLSToExecutionChange.Message.From
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, from))
	syncHeadState(t, testCtx.syncedData, st)
	const variants = 32
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := range variants {
		msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
		msg.SignedBLSToExecutionChange.Signature[0] = byte(i + 1)
		wg.Go(func() {
			if err := service.ProcessMessage(context.Background(), nil, msg); err == nil {
				accepted.Add(1)
			} else {
				assert.ErrorIs(t, err, ErrIgnore)
			}
		})
	}
	wg.Wait()

	require.Equal(t, int32(1), accepted.Load())
	require.Len(t, testCtx.operationsPool.BLSToExecutionChangesPool.Raw(), 1)
}

func TestBlsToExecutionChangeRejectsIncompleteMessage(t *testing.T) {
	testCtx, _ := setupBLSToExecutionChangeTest(t)
	for _, msg := range []*SignedBLSToExecutionChangeForGossip{
		nil,
		{},
		{SignedBLSToExecutionChange: &cltypes.SignedBLSToExecutionChange{}},
	} {
		require.NotPanics(t, func() {
			require.Error(t, testCtx.service.ProcessMessage(context.Background(), nil, msg))
		})
	}
}

func TestBlsToExecutionChangeSecondChangeOfAValidatorInOneBatchIsIgnored(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	service.batchSignatureVerifier = verifier
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	first := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	first.ImmediateVerification = false
	second := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	second.ImmediateVerification = false
	second.SignedBLSToExecutionChange.Message.To = common.Address{9}
	second.SignedBLSToExecutionChange.Signature[0] = 9
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, first.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)

	errs := processInOneBatch(t, verifier, verifier.blsToExecutionChangeVerify,
		func() error { return service.ProcessMessage(context.Background(), nil, first) },
		func() error { return service.ProcessMessage(context.Background(), nil, second) },
	)
	require.NoError(t, errs[0])
	require.ErrorIs(t, errs[1], ErrIgnore, "a second change of the validator must not be accepted")
	require.Equal(t, []*cltypes.SignedBLSToExecutionChange{first.SignedBLSToExecutionChange}, testCtx.operationsPool.BLSToExecutionChangesPool.Raw())
}

func TestBlsToExecutionChangeRestDoesNotRestorePendingGossipClaim(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	service.batchSignatureVerifier = verifier
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	first := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	first.ImmediateVerification = false
	second := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	second.ImmediateVerification = true
	second.SignedBLSToExecutionChange.Message.To = common.Address{9}
	second.SignedBLSToExecutionChange.Signature[0] = 9
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, first.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)
	result := make(chan error, 1)
	go func() { result <- service.ProcessMessage(t.Context(), nil, first) }()
	require.Eventually(t, func() bool { return len(verifier.blsToExecutionChangeVerify) == 1 }, time.Second, time.Millisecond)
	queued := <-verifier.blsToExecutionChangeVerify
	callbacks, err := verifier.processSignatureVerification([]*AggregateVerificationData{queued})
	require.NoError(t, err)
	require.NoError(t, <-result)
	require.Len(t, callbacks, 1)

	events := make(chan *beaconevents.EventStream, 1)
	subscription := testCtx.emitters.Operation().Subscribe(events)
	t.Cleanup(subscription.Unsubscribe)
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, second), ErrIgnore)
	require.Empty(t, testCtx.operationsPool.BLSToExecutionChangesPool.Raw())
	select {
	case <-events:
		t.Fatal("pending gossip change was published")
	default:
	}

	callbacks[0]()
	require.Equal(t, []*cltypes.SignedBLSToExecutionChange{first.SignedBLSToExecutionChange}, testCtx.operationsPool.BLSToExecutionChangesPool.Raw())
}

func TestBlsToExecutionChangeOfASeenValidatorIsIgnoredAfterManyOtherChanges(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	first := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	first.ImmediateVerification = false
	second := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	second.ImmediateVerification = false
	second.SignedBLSToExecutionChange.Message.To = common.Address{9}
	second.SignedBLSToExecutionChange.Signature[0] = 9
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(
		int(validatorIndex),
		matchingWithdrawalCredentials(testCtx.beaconCfg, first.SignedBLSToExecutionChange.Message.From),
	)
	syncHeadState(t, testCtx.syncedData, st)

	require.NoError(t, service.ProcessMessage(context.Background(), nil, first))
	for i := range uint64(16_384) {
		require.True(t, service.seen.claim(validatorIndex+1+i))
	}
	require.Eventually(t, func() bool {
		return testCtx.operationsPool.BLSToExecutionChangesPool.Has(first.SignedBLSToExecutionChange.Signature)
	}, 5*time.Second, time.Millisecond)
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.DeleteIfExist(first.SignedBLSToExecutionChange.Signature))

	require.ErrorIs(t, service.ProcessMessage(context.Background(), nil, second), ErrIgnore,
		"a second change of the validator must be ignored however many other validators changed")
}

func TestBlsToExecutionChangeGossipOfAnUnknownValidatorLeavesTheSeenSetEmpty(t *testing.T) {
	testCtx, st := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	msg := newSignedBLSToExecutionChangeForGossip(1 << 20)
	msg.ImmediateVerification = false
	syncHeadState(t, testCtx.syncedData, st)

	require.Error(t, service.ProcessMessage(context.Background(), nil, msg))
	require.Empty(t, service.seen.bits)
}
