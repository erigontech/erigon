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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	syncpoolmock "github.com/erigontech/erigon/cl/validator/sync_contribution_pool/mock_services"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// newSyncContributionServiceTest returns a service on the mainnet config with a mocked clock and pool.
func newSyncContributionServiceTest(t *testing.T, ctrl *gomock.Controller, params *validator_params.ValidatorParams) (*syncContributionService, *synced_data.SyncedDataManager, *eth_clock.MockEthereumClock, *syncpoolmock.MockSyncContributionPool) {
	cfg := &clparams.MainnetBeaconConfig
	syncedDataManager := synced_data.NewSyncedDataManager(cfg, true)
	ethClock := eth_clock.NewMockEthereumClock(ctrl)
	syncContributionPool := syncpoolmock.NewMockSyncContributionPool(ctrl)
	batchSignatureVerifier := NewBatchSignatureVerifier(t.Context(), nil)
	go batchSignatureVerifier.Start()
	s := NewSyncContributionService(syncedDataManager, cfg, syncContributionPool, ethClock, beaconevents.NewEventEmitter(), batchSignatureVerifier, params, true)
	return s.(*syncContributionService), syncedDataManager, ethClock, syncContributionPool
}

func setupSyncContributionServiceTest(t *testing.T, ctrl *gomock.Controller) (SyncContributionService, *synced_data.SyncedDataManager, *eth_clock.MockEthereumClock) {
	s, syncedDataManager, ethClock, syncContributionPool := newSyncContributionServiceTest(t, ctrl, validator_params.NewValidatorParams())
	syncContributionPool.EXPECT().AddSyncContribution(gomock.Any()).Return(nil).AnyTimes()
	return s, syncedDataManager, ethClock
}

func getObjectsForSyncContributionServiceTest() (*state.CachingBeaconState, *SignedContributionAndProofForGossip) {
	state := syncCommitteeTestHead()
	br, _ := state.BlockRoot()
	aggBits := make([]byte, 16)
	aggBits[0] = 1
	msg := &SignedContributionAndProofForGossip{
		SignedContributionAndProof: &cltypes.SignedContributionAndProof{
			Message: &cltypes.ContributionAndProof{
				AggregatorIndex: 0,
				Contribution: &cltypes.Contribution{
					Slot:              state.Slot(),
					BeaconBlockRoot:   br,
					SubcommitteeIndex: 0,
					AggregationBits:   aggBits,
				},
			},
		},
		ImmediateVerification: true,
	}

	return state, msg
}

func TestSyncContributionServiceUnsynced(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, _, _ := setupSyncContributionServiceTest(t, ctrl)
	_, msg := getObjectsForSyncContributionServiceTest()
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.Error(t, err)
}

func TestSyncContributionIgnorePhase0(t *testing.T) {
	s, synced, clock := setupSyncContributionServiceTest(t, gomock.NewController(t))
	cfg := &clparams.MainnetBeaconConfig
	require.NoError(t, synced.OnOwnedHeadStateWithBlockRoot(state.New(cfg), common.Hash{}))
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(uint64(0)).Return(true).AnyTimes()
	bits := make([]byte, cfg.SyncCommitteeAggregationBitsSize())
	bits[0] = 1
	msg := &SignedContributionAndProofForGossip{SignedContributionAndProof: &cltypes.SignedContributionAndProof{
		Message: &cltypes.ContributionAndProof{Contribution: &cltypes.Contribution{AggregationBits: bits}},
	}}
	require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, msg), ErrIgnore)
}

func TestSyncContributionIgnorePhase0SlotAtAltair(t *testing.T) {
	for _, mode := range []string{"batched", "immediate"} {
		t.Run(mode, func(t *testing.T) {
			tc := setupGossipContributionTest(t, 1)
			head, clock := altairSyncCommitteeTestHead(t)
			altair := head.Slot()
			require.NoError(t, tc.s.syncedDataManager.OnOwnedHeadStateWithBlockRoot(head, common.Hash{}))
			tc.s.ethClock = clock
			tc.msg.ImmediateVerification = mode == "immediate"
			contribution := tc.msg.SignedContributionAndProof.Message.Contribution
			contribution.Slot = altair - 1
			require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg), ErrIgnore)
			tc.requireEvents(t, 0)
			contribution.Slot = altair
			require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
			tc.requireEvents(t, 1)
		})
	}
}

func TestSyncContributionServiceBadTiming(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(false).AnyTimes()
	state, msg := getObjectsForSyncContributionServiceTest()
	require.NoError(t, sd.OnHeadState(state))
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.Error(t, err)
}

func TestSyncContributionServiceBadSubcommitteeIndex(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	state, msg := getObjectsForSyncContributionServiceTest()
	require.NoError(t, sd.OnHeadState(state))
	msg.SignedContributionAndProof.Message.Contribution.SubcommitteeIndex = 1000
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.Error(t, err)
}

func TestSyncContributionServiceBadAggregationBits(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	state, msg := getObjectsForSyncContributionServiceTest()
	require.NoError(t, sd.OnHeadState(state))
	msg.SignedContributionAndProof.Message.Contribution.AggregationBits = make([]byte, 16)
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.Error(t, err)
}

func TestSyncContributionServiceRejectsAggregationBitsOfTheWrongLength(t *testing.T) {
	for _, length := range []int{1, cltypes.DefaultSyncCommitteeAggregationBitsSize + 1} {
		t.Run(fmt.Sprint(length), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
			clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
			state, msg := getObjectsForSyncContributionServiceTest()
			require.NoError(t, sd.OnHeadState(state))
			bits := make([]byte, length)
			bits[0] = 1
			msg.SignedContributionAndProof.Message.Contribution.AggregationBits = bits
			require.NotPanics(t, func() { require.ErrorIs(t, s.ProcessMessage(t.Context(), nil, msg), errContributionBitsLength) })
		})
	}
}

func TestSyncContributionServiceBadAggregator(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	state, msg := getObjectsForSyncContributionServiceTest()
	require.NoError(t, state.SetCurrentSyncCommittee(&solid.SyncCommittee{}))
	require.NoError(t, state.SetNextSyncCommittee(&solid.SyncCommittee{}))
	require.NoError(t, sd.OnHeadState(state))
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.Error(t, err)
}

func TestSyncContributionServiceSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockFuncs := &mockFuncs{ctrl: ctrl}
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(mockFuncs.BlsVerifyMultipleSignatures)
	s, sd, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	ctrl.RecordCall(mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
	state, msg := getObjectsForSyncContributionServiceTest()
	require.NoError(t, sd.OnHeadState(state))
	err := s.ProcessMessage(context.TODO(), nil, msg)
	require.NoError(t, err)
	err = s.ProcessMessage(context.TODO(), nil, msg)
	require.NoError(t, err) // Silent ignore: returns nil when seen before
}

func TestSyncSubcommitteePubkeysUseTheCommitteeOfTheContributionSlot(t *testing.T) {
	_, _, head := tests.GetBellatrixRandom()
	cfg := head.BeaconConfig()
	nextPeriod := cfg.RoundSlotToSyncCommitteePeriod(head.Slot()) + cfg.SlotsPerEpoch*cfg.EpochsPerSyncCommitteePeriod
	current, next := head.CurrentSyncCommittee().Copy(), head.NextSyncCommittee().Copy()
	currentKeys, nextKeys := current.GetCommittee(), next.GetCommittee()
	currentKeys[0], nextKeys[0] = common.Bytes48{0xaa}, common.Bytes48{0xbb}
	current.SetCommittee(currentKeys)
	next.SetCommittee(nextKeys)
	require.NoError(t, head.SetCurrentSyncCommittee(current))
	require.NoError(t, head.SetNextSyncCommittee(next))
	s := &syncContributionService{beaconCfg: cfg}

	// The head has not imported the last block of the period yet; the next committee signs for that slot.
	require.NoError(t, head.SetSlot(nextPeriod-2))
	pubkeys, err := s.getSyncSubcommitteePubkeys(head, nextPeriod-1, 0)
	require.NoError(t, err)
	require.Equal(t, common.Bytes48{0xbb}, pubkeys[0])

	// The head is at the last slot of the period; the current committee signed for the slot before.
	require.NoError(t, head.SetSlot(nextPeriod-1))
	pubkeys, err = s.getSyncSubcommitteePubkeys(head, nextPeriod-2, 0)
	require.NoError(t, err)
	require.Equal(t, common.Bytes48{0xaa}, pubkeys[0])
}

// The aggregator check does not depend on the state, so it runs before the committee lookup: a
// non-aggregator is rejected even when the head state does not hold the committee that signs for
// the contribution slot, and an aggregator is ignored.
func TestSyncContributionServiceCommitteeNotInHeadState(t *testing.T) {
	for _, tt := range []struct {
		name           string
		selectionProof byte // the first byte of a selection proof that selects (1) or does not select (0) an aggregator
		wantIgnore     bool
	}{
		{"non-aggregator", 0, false},
		{"aggregator", 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cfg := &clparams.MainnetBeaconConfig
			syncedData := synced_data.NewSyncedDataManager(cfg, true)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
			verifier := NewBatchSignatureVerifier(t.Context(), nil)
			s := NewSyncContributionService(syncedData, cfg, syncpoolmock.NewMockSyncContributionPool(ctrl), clock, beaconevents.NewEventEmitter(), verifier, validator_params.NewValidatorParams(), false)
			head, msg := getObjectsForSyncContributionServiceTest()
			require.NoError(t, syncedData.OnHeadState(head))
			contribution := msg.SignedContributionAndProof.Message
			contribution.Contribution.Slot = head.Slot() + 2*cfg.SlotsPerEpoch*cfg.EpochsPerSyncCommitteePeriod
			contribution.SelectionProof[0] = tt.selectionProof

			err := s.ProcessMessage(t.Context(), nil, msg)
			if tt.wantIgnore {
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorIs(t, err, state.ErrSyncCommitteeNotInState)
				return
			}
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrIgnore)
		})
	}
}

func TestSyncContributionServiceSeenSetIsBounded(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, _, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	service := s.(*syncContributionService)
	contribution := func(slot uint64) *cltypes.ContributionAndProof {
		return &cltypes.ContributionAndProof{Contribution: &cltypes.Contribution{Slot: slot}}
	}

	slots := 100 * service.beaconCfg.SyncCommitteeSize
	for slot := range slots {
		_, _ = service.recordContribution(contribution(slot), common.Hash{})
	}
	require.False(t, service.seenSyncCommitteeContributions.Contains(contributionKey(contribution(0))))
	require.True(t, service.seenSyncCommitteeContributions.Contains(contributionKey(contribution(slots-1))))
}

func TestSyncContributionServiceSeenSetHoldsThreeSlots(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	s, _, clock := setupSyncContributionServiceTest(t, ctrl)
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	service := s.(*syncContributionService)
	contribution := func(slot, aggregator uint64) *cltypes.ContributionAndProof {
		return &cltypes.ContributionAndProof{AggregatorIndex: aggregator, Contribution: &cltypes.Contribution{Slot: slot}}
	}

	for slot := range uint64(3) {
		for aggregator := range service.beaconCfg.SyncCommitteeSize {
			_, _ = service.recordContribution(contribution(slot, aggregator), common.Hash{})
		}
	}
	require.True(t, service.seenSyncCommitteeContributions.Contains(contributionKey(contribution(0, 0))))
}

// gossipContributionTest is a service whose local validators include every validator of the state, so a verified
// gossip contribution is added to the pool.
type gossipContributionTest struct {
	s      *syncContributionService
	msg    *SignedContributionAndProofForGossip
	events chan *beaconevents.EventStream
	valid  atomic.Bool // the verdict of the signature check
	// slotEndsDuringVerification makes the clock stop admitting the slot once the signature check ran.
	slotEndsDuringVerification atomic.Bool
	slotEnded                  atomic.Bool
}

// setupGossipContributionTest expects the given number of contributions to be added to the pool.
func setupGossipContributionTest(t *testing.T, stored int) *gossipContributionTest {
	t.Helper()
	ctrl := gomock.NewController(t)
	tc := &gossipContributionTest{}
	tc.valid.Store(true)
	mockFuncs := &mockFuncs{ctrl: ctrl}
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(mockFuncs.BlsVerifyMultipleSignatures)
	ctrl.RecordCall(mockFuncs, "BlsVerifyMultipleSignatures", gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_, _, _ [][]byte) (bool, error) {
		if tc.slotEndsDuringVerification.Load() {
			tc.slotEnded.Store(true)
		}
		return tc.valid.Load(), nil
	}).AnyTimes()

	state, msg := getObjectsForSyncContributionServiceTest()
	params := validator_params.NewValidatorParams()
	for i := range state.ValidatorLength() {
		params.AddAttachedValidator(uint64(i))
	}
	s, syncedDataManager, ethClock, pool := newSyncContributionServiceTest(t, ctrl, params)
	require.NoError(t, syncedDataManager.OnHeadState(state))
	ethClock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).DoAndReturn(func(uint64) bool { return !tc.slotEnded.Load() }).AnyTimes()
	pool.EXPECT().AddSyncContribution(gomock.Any()).Return(nil).Times(stored)
	// The channel holds more events than any test sends, so the test subscriber never misses one.
	tc.events = make(chan *beaconevents.EventStream, 64)
	t.Cleanup(s.emitters.Operation().Subscribe(tc.events).Unsubscribe)
	msg.ImmediateVerification = false
	tc.s, tc.msg = s, msg
	return tc
}

// requireEvents checks that n contribution events were emitted.
func (tc *gossipContributionTest) requireEvents(t *testing.T, n int) {
	t.Helper()
	require.Len(t, tc.events, n)
	for range n {
		require.Equal(t, beaconevents.OpContributionProof, (<-tc.events).Event)
	}
}

// withBits returns a contribution of the same aggregator, slot and subcommittee with other aggregation bits.
func withBits(msg *SignedContributionAndProofForGossip, bits byte) *SignedContributionAndProofForGossip {
	other := msg.SignedContributionAndProof.Message.Contribution.Copy()
	other.AggregationBits[0] = bits
	return &SignedContributionAndProofForGossip{SignedContributionAndProof: &cltypes.SignedContributionAndProof{
		Message: &cltypes.ContributionAndProof{AggregatorIndex: msg.SignedContributionAndProof.Message.AggregatorIndex, Contribution: other},
	}}
}

func TestSyncContributionGossipRejectsInvalidSignatureBeforeAccepting(t *testing.T) {
	tc := setupGossipContributionTest(t, 0)
	tc.valid.Store(false)
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg), ErrInvalidBlsSignature)
	tc.requireEvents(t, 0)
}

func TestSyncContributionGossipAcceptsAValidContributionAfterAnInvalidOne(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	tc.valid.Store(false)
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, withBits(tc.msg, 3)), ErrInvalidBlsSignature)
	tc.valid.Store(true)
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
	tc.requireEvents(t, 1)
}

func TestSyncContributionGossipIgnoresAnotherContributionOfTheAggregator(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, withBits(tc.msg, 3)), ErrIgnore)
	tc.requireEvents(t, 1)
}

func TestSyncContributionGossipAcceptsOneOfConcurrentContributionsOfTheAggregator(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	var accepted, ignored atomic.Int64
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			err := tc.s.ProcessMessage(t.Context(), nil, withBits(tc.msg, byte(i+1)))
			switch {
			case err == nil:
				accepted.Add(1)
			case errors.Is(err, ErrIgnore):
				ignored.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, accepted.Load())
	require.EqualValues(t, 31, ignored.Load())
	tc.requireEvents(t, 1)
}

func TestSyncContributionGossipAcceptsWithoutLocalProposer(t *testing.T) {
	tc := setupGossipContributionTest(t, 0)
	tc.s.validatorParams = validator_params.NewValidatorParams()
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, withBits(tc.msg, 3)), ErrIgnore)
	tc.requireEvents(t, 1)
}

func TestSyncContributionGossipRejectsInvalidSignatureWithoutLocalProposer(t *testing.T) {
	tc := setupGossipContributionTest(t, 0)
	tc.s.validatorParams = validator_params.NewValidatorParams()
	tc.valid.Store(false)
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg), ErrInvalidBlsSignature)
	tc.requireEvents(t, 0)
}

func TestSyncContributionAPIIsAddedToThePoolWithoutLocalProposer(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	tc.s.validatorParams = validator_params.NewValidatorParams()
	tc.msg.ImmediateVerification = true
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
	tc.requireEvents(t, 1)
}

func TestSyncContributionAPIResubmissionIsAddedToThePoolWithoutLocalProposer(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	tc.s.validatorParams = validator_params.NewValidatorParams()
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))

	same := *tc.msg
	same.ImmediateVerification = true
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, &same))
	tc.requireEvents(t, 1)
}

// The spec checks the slot once, before the signatures, so a contribution whose slot ends during verification is
// accepted, and recorded so that no other contribution of its aggregator is accepted.
func TestSyncContributionGossipAcceptsAndRecordsAContributionWhoseSlotEndsDuringVerification(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	tc.slotEndsDuringVerification.Store(true)
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))
	require.True(t, tc.s.seenSyncCommitteeContributions.Contains(contributionKey(tc.msg.SignedContributionAndProof.Message)))
	tc.requireEvents(t, 1)
}

func TestSyncContributionAPIResubmissionMustMatchTheVerifiedContribution(t *testing.T) {
	tc := setupGossipContributionTest(t, 2)
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, tc.msg))

	same := *tc.msg
	same.ImmediateVerification = true
	require.NoError(t, tc.s.ProcessMessage(t.Context(), nil, &same))

	forged := *tc.msg.SignedContributionAndProof
	forged.Signature[0] = 0xff
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, &SignedContributionAndProofForGossip{SignedContributionAndProof: &forged, ImmediateVerification: true}), ErrIgnore)

	// HashSSZ zero-pads the bits, so longer bits with an extra zero byte have the root of the verified contribution.
	padded := *tc.msg.SignedContributionAndProof
	message := *padded.Message
	message.Contribution = message.Contribution.Copy()
	message.Contribution.AggregationBits = append(message.Contribution.AggregationBits, 0)
	padded.Message = &message
	require.ErrorIs(t, tc.s.ProcessMessage(t.Context(), nil, &SignedContributionAndProofForGossip{SignedContributionAndProof: &padded, ImmediateVerification: true}), errContributionBitsLength)
	tc.requireEvents(t, 1)
}

// The contribution event goes to Beacon API subscribers before the gossip validator returns, so a subscriber that
// does not read must not hold the validation back.
func TestSyncContributionGossipIsNotBlockedByAStalledEventSubscriber(t *testing.T) {
	tc := setupGossipContributionTest(t, 1)
	stalled := make(chan *beaconevents.EventStream)
	t.Cleanup(tc.s.emitters.Operation().Subscribe(stalled).Unsubscribe)

	done := make(chan error, 1)
	go func() { done <- tc.s.ProcessMessage(t.Context(), nil, tc.msg) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("a stalled event subscriber blocked the gossip validation")
	}
	tc.requireEvents(t, 1)
}

// From Fulu the proposer lookahead holds the proposers of the current and the next epoch, so nothing is computed.
func TestSyncContributionLocalProposerIsReadFromTheLookahead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0, 0, 0, 0
	headState := state.New(&cfg)
	require.NoError(t, headState.SetSlot(3*cfg.SlotsPerEpoch))
	headState.SetVersion(clparams.FuluVersion)
	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range lookahead.Length() {
		lookahead.Set(i, uint64(1000+i))
	}
	headState.SetProposerLookahead(lookahead)

	isLocalProposer := func(attached uint64) bool {
		params := validator_params.NewValidatorParams()
		params.AddAttachedValidator(attached)
		s := NewSyncContributionService(nil, &cfg, nil, nil, nil, nil, params, true).(*syncContributionService)
		return s.isLocalValidatorProposer(headState)
	}
	require.True(t, isLocalProposer(1003), "a proposer of the current epoch")
	require.True(t, isLocalProposer(1040), "a proposer of the next epoch")
	require.False(t, isLocalProposer(7))
}
