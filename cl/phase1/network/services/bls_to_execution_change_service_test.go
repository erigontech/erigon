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
	"testing"
	"time"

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
)

type blsToExecutionChangeTestContext struct {
	gomockCtrl     *gomock.Controller
	operationsPool *pool.OperationsPool
	syncedData     *synced_data.SyncedDataManager
	beaconCfg      *clparams.BeaconChainConfig
	clock          *eth_clock.MockEthereumClock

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
		syncedData:     syncedData,
		beaconCfg:      &clparams.MainnetBeaconConfig,
		clock:          clock,
		service:        NewBLSToExecutionChangeService(*operationsPool, beaconevents.NewEventEmitter(), syncedData, &clparams.MainnetBeaconConfig, clock, batchSignatureVerifier),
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
			name: "gossip ignores a change before the Capella epoch",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, _ *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				msg.ImmediateVerification = false
				testCtx.clock.EXPECT().Now().Return(time.Unix(0, 0)).Times(1)
				testCtx.clock.EXPECT().GetSlotByTime(gomock.Any()).Return(uint64(0)).Times(1)
				testCtx.clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(testCtx.beaconCfg.CapellaForkEpoch - 1).Times(1)
			},
			wantErr: ErrIgnore,
		},
		{
			name: "gossip accepts a change while the head is still pre-Capella",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, _ *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				msg.ImmediateVerification = false
				_, bellatrixState, _ := tests.GetBellatrixRandom()
				bellatrixState.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
				syncHeadState(t, testCtx.syncedData, bellatrixState)
				testCtx.clock.EXPECT().Now().Return(time.Unix(0, 0)).AnyTimes()
				testCtx.clock.EXPECT().GetSlotByTime(gomock.Any()).Return(uint64(0)).AnyTimes()
				testCtx.clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(testCtx.beaconCfg.CapellaForkEpoch).AnyTimes()
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).AnyTimes()
				testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
			},
			// Gossip verification is asynchronous; the change is only stored after the batch verifier runs.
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
			name: "immediate verification ignores a different change for a seen validator",
			prepare: func(t *testing.T, testCtx *blsToExecutionChangeTestContext, st *state.CachingBeaconState, msg *SignedBLSToExecutionChangeForGossip) {
				accepted := *msg.SignedBLSToExecutionChange
				accepted.Signature = [96]byte{9}
				testCtx.service.(*blsToExecutionChangeService).seen.Add(validatorIndex, &accepted)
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

func TestBlsToExecutionChangeIgnoresVerifiedChangeThePoolSkips(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
	syncHeadState(t, testCtx.syncedData, st)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(2)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	require.NoError(t, testCtx.service.ProcessMessage(context.Background(), nil, msg))

	// The pool entry and the validator cache entry expire, but the pool still remembers the signature.
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.DeleteIfExist(msg.SignedBLSToExecutionChange.Signature))
	testCtx.service.(*blsToExecutionChangeService).seen.Remove(validatorIndex)

	require.ErrorIs(t, testCtx.service.ProcessMessage(context.Background(), nil, msg), ErrIgnore)
	require.False(t, testCtx.operationsPool.BLSToExecutionChangesPool.Has(msg.SignedBLSToExecutionChange.Signature))
	require.True(t, testCtx.gomockCtrl.Satisfied())
}

func TestBlsToExecutionChangeRepublishesAnAcceptedChangeAfterPoolEviction(t *testing.T) {
	const validatorIndex = uint64(1)
	testCtx, st := setupBLSToExecutionChangeTest(t)
	msg := newSignedBLSToExecutionChangeForGossip(validatorIndex)
	st.ValidatorSet().SetWithdrawalCredentialForValidatorAtIndex(int(validatorIndex), matchingWithdrawalCredentials(testCtx.beaconCfg, msg.SignedBLSToExecutionChange.Message.From))
	syncHeadState(t, testCtx.syncedData, st)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "ComputeSigningRoot", msg.SignedBLSToExecutionChange.Message, gomock.Any()).Return([32]byte{}, nil).Times(2)
	testCtx.gomockCtrl.RecordCall(testCtx.mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).Times(2)
	require.NoError(t, testCtx.service.ProcessMessage(context.Background(), nil, msg))

	// The pool is smaller than the validator cache, so it can drop a change the service still holds.
	require.True(t, testCtx.operationsPool.BLSToExecutionChangesPool.DeleteIfExist(msg.SignedBLSToExecutionChange.Signature))

	require.NoError(t, testCtx.service.ProcessMessage(context.Background(), nil, msg))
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
	testCtx.clock.EXPECT().Now().Return(time.Unix(0, 0)).Times(1)
	testCtx.clock.EXPECT().GetSlotByTime(gomock.Any()).Return(uint64(0)).Times(1)
	testCtx.clock.EXPECT().GetEpochAtSlot(gomock.Any()).Return(testCtx.beaconCfg.CapellaForkEpoch).Times(1)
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
	testCtx, _ := setupBLSToExecutionChangeTest(t)
	service := testCtx.service.(*blsToExecutionChangeService)
	const variants = 32
	var wg sync.WaitGroup
	for i := range variants {
		change := newSignedBLSToExecutionChangeForGossip(validatorIndex).SignedBLSToExecutionChange
		change.Signature[0] = byte(i + 1)
		wg.Go(func() {
			service.storeVerifiedChange(change)
		})
	}
	wg.Wait()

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
