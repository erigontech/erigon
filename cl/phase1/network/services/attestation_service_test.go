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
	"errors"
	"log"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/aggregation"
	mockAggregation "github.com/erigontech/erigon/cl/aggregation/mock_services"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
	erigonlog "github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

var (
	mockSlot          = uint64(64)
	mockEpoch         = uint64(2)
	mockSlotsPerEpoch = uint64(32)
	attData           = &solid.AttestationData{
		Slot:            mockSlot,
		CommitteeIndex:  2,
		BeaconBlockRoot: [32]byte{0, 4, 2, 6},
		Source:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
		Target:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
	}

	att = &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0b00000001, 1}, 2048),
		Data:            attData,
		Signature:       [96]byte{'a', 'b', 'c', 'd', 'e', 'f'},
	}
)

// expectClockInGossipWindow makes a mock clock place every slot up to *latestSlot in inGossipSlotWindow.
func expectClockInGossipWindow(clock *eth_clock.MockEthereumClock, latestSlot *uint64) {
	clock.EXPECT().Now().Return(time.Unix(0, 0)).AnyTimes()
	clock.EXPECT().GetSlotTime(gomock.Any()).Return(time.Unix(0, 0)).AnyTimes()
	clock.EXPECT().GetSlotByTime(gomock.Any()).DoAndReturn(func(time.Time) uint64 { return *latestSlot }).AnyTimes()
}

type attestationTestSuite struct {
	suite.Suite
	gomockCtrl      *gomock.Controller
	mockForkChoice  *mock_services.ForkChoiceStorageMock
	syncedData      synced_data.SyncedData
	aggregationPool *mockAggregation.MockAggregationPool
	ethClock        *eth_clock.MockEthereumClock
	latestSlot      uint64
	attService      AttestationService
	beaconConfig    *clparams.BeaconChainConfig
	emitters        *beaconevents.EventEmitter
	currentSlotCall *gomock.Call
}

func (t *attestationTestSuite) SetupTest() {
	t.setupWithConfig(&clparams.BeaconChainConfig{
		SlotsPerEpoch:        mockSlotsPerEpoch,
		MaxCommitteesPerSlot: 64,
		ElectraForkEpoch:     100000,
	})
}

func (t *attestationTestSuite) setupWithConfig(cfg *clparams.BeaconChainConfig) {
	saveSignatureGlobals(t.T())
	saveCommitteeGlobals(t.T())
	t.gomockCtrl = gomock.NewController(t.T())
	t.mockForkChoice = &mock_services.ForkChoiceStorageMock{}
	_, st, _ := tests.GetBellatrixRandom()
	t.syncedData = synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	t.Require().NoError(t.syncedData.OnHeadState(st))
	t.syncedData.(*synced_data.SyncedDataManager).OnSelectedHead(t.syncedData.HeadRoot(), t.syncedData.HeadSlot())
	t.aggregationPool = mockAggregation.NewMockAggregationPool(t.gomockCtrl)
	t.ethClock = eth_clock.NewMockEthereumClock(t.gomockCtrl)
	t.latestSlot = math.MaxUint64
	expectClockInGossipWindow(t.ethClock, &t.latestSlot)
	t.beaconConfig = cfg
	netConfig := &clparams.NetworkConfig{}
	emitters := beaconevents.NewEventEmitter()
	t.emitters = emitters
	computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) { return [32]byte{}, nil }
	batchSignatureVerifier := NewBatchSignatureVerifier(t.T().Context(), nil)
	ctx, cn := context.WithCancel(context.Background())
	cn()
	t.attService = NewAttestationService(ctx, t.mockForkChoice, t.aggregationPool, t.ethClock, t.syncedData, t.beaconConfig, netConfig, emitters, batchSignatureVerifier, false)
}

func (t *attestationTestSuite) TearDownTest() {
	t.gomockCtrl.Finish()
}

func (t *attestationTestSuite) TestAttestationProcessMessage() {
	type args struct {
		ctx    context.Context
		subnet *uint64
		msg    *solid.Attestation
	}
	tests := []struct {
		name        string
		wantErr     bool
		reject      bool
		errContains string
		mock        func()
		args        args
	}{
		{
			name: "Test attestation with committee index out of range",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				t.addValidAttestationPath(attData)
			},
			args: args{
				ctx:    context.Background(),
				subnet: nil,
				msg:    att,
			},
			wantErr: true,
			reject:  true,
		},
		{
			name: "Test attestation with wrong subnet",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 5
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 2
				}
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.addValidAttestationPath(attData)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr: true,
			reject:  true,
		},
		{
			name: "Test attestation with wrong slot (current_slot < slot)",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 5
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.latestSlot = 1
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr:     true,
			errContains: "not in propagation range",
		},
		{
			name: "Attestation is aggregated",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 5
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				t.addValidAttestationPath(attData)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{0b10000001, 1}, 2048),
					Data:            attData,
					Signature:       [96]byte{0, 1, 2, 3, 4, 5},
				},
			},
			wantErr: true,
			reject:  true,
		},
		{
			name: "Attestation is empty",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 5
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				t.addValidAttestationPath(attData)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg: &solid.Attestation{
					AggregationBits: solid.BitlistFromBytes([]byte{0b0, 1}, 2048),
					Data:            attData,
					Signature:       [96]byte{0, 1, 2, 3, 4, 5},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid signature",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 5
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
					return [32]byte{}, nil
				}
				t.addValidAttestationPath(attData)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr: true,
			reject:  true,
		},
		{
			name: "block header not found",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
					return [32]byte{}, nil
				}
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr: true,
		},
		{
			name: "invalid target block",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
					return [32]byte{}, nil
				}
				t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
					att.Data.BeaconBlockRoot: {}, // wrong block root
				}
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr: true,
		},
		{
			name: "invalid finality checkpoint",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
					return [32]byte{}, nil
				}
				t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
					att.Data.BeaconBlockRoot: {},
				}
				mockFinalizedCheckPoint := &solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
				t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
					mockEpoch * mockSlotsPerEpoch:                     {Root: att.Data.Target.Root},
					mockFinalizedCheckPoint.Epoch * mockSlotsPerEpoch: {}, // wrong block root
				}
				t.mockForkChoice.FinalizedCheckpointVal = *mockFinalizedCheckPoint
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
			wantErr: true,
		},
		{
			name: "success",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
				computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
					return [32]byte{}, nil
				}
				blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
					return true, nil
				})
				t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
					att.Data.BeaconBlockRoot: {},
				}

				mockFinalizedCheckPoint := &solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
				t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
					mockEpoch * mockSlotsPerEpoch:                     {Root: att.Data.Target.Root},
					mockFinalizedCheckPoint.Epoch * mockSlotsPerEpoch: {Root: mockFinalizedCheckPoint.Root},
				}
				t.mockForkChoice.FinalizedCheckpointVal = *mockFinalizedCheckPoint
				t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(nil).Times(1)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg:    att,
			},
		},
	}

	for _, tt := range tests {
		log.Printf("test case: %s", tt.name)
		t.SetupTest()
		tt.mock()
		err := t.attService.ProcessMessage(tt.args.ctx, tt.args.subnet, &AttestationForGossip{
			Attestation:      tt.args.msg,
			ImmediateProcess: true,
		})
		time.Sleep(time.Millisecond * 60)
		if tt.wantErr {
			t.Require().Error(err)
			if tt.reject {
				t.Require().NotErrorIs(err, ErrIgnore)
			}
			if tt.errContains != "" {
				t.Require().ErrorIs(err, ErrIgnore)
				t.Require().ErrorContains(err, tt.errContains)
			}
		} else {
			t.Require().NoError(err)
		}

		t.True(t.gomockCtrl.Satisfied())
	}
}

func (t *attestationTestSuite) addValidAttestationPath(data *solid.AttestationData) {
	finalized := solid.Checkpoint{Root: common.Hash{0x33}, Epoch: data.Target.Epoch - 1}
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{data.BeaconBlockRoot: {}}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		data.Target.Epoch * t.beaconConfig.SlotsPerEpoch: {Root: data.Target.Root},
		finalized.Epoch * t.beaconConfig.SlotsPerEpoch:   {Root: finalized.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalized
}

func (t *attestationTestSuite) setupTargetShufflingAttestation(version clparams.StateVersion) (*state.CachingBeaconState, uint64, uint64) {
	return t.setupTargetShufflingAttestationAt(version, 0)
}

func (t *attestationTestSuite) setupTargetShufflingAttestationAt(version clparams.StateVersion, slotOffset uint64) (*state.CachingBeaconState, uint64, uint64) {
	cfg := clparams.MainnetBeaconConfig
	if version >= clparams.ElectraVersion {
		cfg.AltairForkEpoch = 0
		cfg.BellatrixForkEpoch = 0
		cfg.CapellaForkEpoch = 0
		cfg.DenebForkEpoch = 0
		cfg.ElectraForkEpoch = 0
		cfg.FuluForkEpoch = cfg.FarFutureEpoch
		cfg.GloasForkEpoch = cfg.FarFutureEpoch
	}
	_, headState, _ := tests.GetBellatrixRandom()
	t.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	t.Require().NoError(t.syncedData.OnHeadState(headState))
	t.beaconConfig = &cfg
	t.mockForkChoice = &mock_services.ForkChoiceStorageMock{
		HeadLacksTargetShuffling: true,
		Headers:                  make(map[common.Hash]*cltypes.BeaconBlockHeader),
		Ancestors:                make(map[uint64]forkchoice.ForkChoiceNode),
	}
	t.ethClock = eth_clock.NewMockEthereumClock(t.gomockCtrl)
	expectClockInGossipWindow(t.ethClock, &t.latestSlot)
	slot := headState.Slot() + slotOffset
	epoch := slot / cfg.SlotsPerEpoch
	t.ethClock.EXPECT().GetEpochAtSlot(slot).Return(epoch).Times(1)
	t.currentSlotCall = t.ethClock.EXPECT().GetCurrentSlot().Return(slot).Times(1)
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, slot, slotsPerEpoch uint64) uint64 {
		return headState.CommitteeCount(slot / slotsPerEpoch)
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 { return 1 }
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return true, nil })
	ctx, cancel := context.WithCancel(context.Background())
	t.T().Cleanup(cancel)
	verifier := NewBatchSignatureVerifier(ctx, nil)
	t.attService = NewAttestationService(ctx, t.mockForkChoice, t.aggregationPool, t.ethClock, t.syncedData, &cfg, &clparams.NetworkConfig{}, t.emitters, verifier, false)
	return headState, slot, epoch
}

func (t *attestationTestSuite) targetShufflingAttestationData(slot, epoch uint64) *solid.AttestationData {
	return &solid.AttestationData{
		Slot:            slot,
		BeaconBlockRoot: common.Hash{0x81},
		Source:          solid.Checkpoint{Epoch: epoch - 1, Root: common.Hash{0x71}},
		Target:          solid.Checkpoint{Epoch: epoch, Root: common.Hash{0x72}},
	}
}

func (t *attestationTestSuite) addTargetShufflingAncestors(data *solid.AttestationData) {
	finalized := solid.Checkpoint{Epoch: data.Target.Epoch - 1, Root: common.Hash{0x73}}
	t.mockForkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	t.mockForkChoice.Ancestors[data.Target.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	t.mockForkChoice.Ancestors[finalized.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: finalized.Root}
	t.mockForkChoice.FinalizedCheckpointVal = finalized
}

func validatorOutsideCommittee(t *testing.T, validatorCount int, committee []uint32) uint64 {
	for index := range validatorCount {
		if !slices.Contains(committee, uint32(index)) {
			return uint64(index)
		}
	}
	require.FailNow(t, "committee contains every validator")
	return 0
}

func (t *attestationTestSuite) TestElectraAttestationUsesTargetShuffling() {
	for _, tc := range []struct {
		name        string
		fcr         bool
		blockOffset uint64
	}{
		{"observer", false, 0}, {"fast confirmation", true, 0}, {"block after vote", true, 1},
	} {
		t.Run(tc.name, func() {
			headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
			capture := &captureAttestingIndicesForkChoice{ForkChoiceStorageMock: t.mockForkChoice}
			service := t.attService.(*attestationService)
			service.enableFastConfirmation = tc.fcr
			service.forkchoiceStore = capture
			var callOrder []string
			blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
				callOrder = append(callOrder, "bls")
				return true, nil
			})
			data := t.targetShufflingAttestationData(slot, epoch)
			headCommittee, err := headState.GetBeaconCommitee(slot, 0)
			t.Require().NoError(err)
			attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
			singleAttestation := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
			t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
				t.Require().Equal([]string{"bls"}, callOrder)
				callOrder = append(callOrder, "target")
				t.Require().Equal(data.Target, target)
				t.Require().Equal(slot, gotSlot)
				t.Require().Equal(singleAttestation.CommitteeIndex, committeeIndex)
				return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
			}
			t.addTargetShufflingAncestors(data)
			t.mockForkChoice.Headers[data.BeaconBlockRoot].Slot += tc.blockOffset
			t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).Times(1)

			err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
				SingleAttestation: singleAttestation,
				ImmediateProcess:  true,
			})
			t.Require().NoError(err)
			t.Require().Equal([]string{"bls", "target", "bls"}, callOrder)
			if tc.fcr && tc.blockOffset == 0 {
				t.Require().Equal([]uint64{attester}, capture.attestingIndices)
			} else {
				t.Require().Empty(capture.attestingIndices)
			}
		})
	}
}

type attestedRootRecorder struct {
	*mock_services.ForkChoiceStorageMock
	mu    sync.Mutex
	roots []common.Hash
}

func (f *attestedRootRecorder) ProcessAttestingIndicies(att *solid.Attestation, _ []uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.roots = append(f.roots, att.Data.BeaconBlockRoot)
}

func (f *attestedRootRecorder) recorded() []common.Hash {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.roots)
}

func (t *attestationTestSuite) recordPooledRoots() func() []common.Hash {
	var mu sync.Mutex
	var roots []common.Hash
	t.aggregationPool = mockAggregation.NewMockAggregationPool(t.gomockCtrl)
	t.attService.(*attestationService).aggregationPool = t.aggregationPool
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).DoAndReturn(func(att *solid.Attestation, _ *bls.Signature) error {
		mu.Lock()
		defer mu.Unlock()
		roots = append(roots, att.Data.BeaconBlockRoot)
		return nil
	}).AnyTimes()
	return func() []common.Hash {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(roots)
	}
}

func (t *attestationTestSuite) setupElectraVote() (uint64, *solid.AttestationData) {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	t.ethClock.EXPECT().GetEpochAtSlot(slot).Return(epoch).AnyTimes()
	t.currentSlotCall.AnyTimes()
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(headCommittee)
	t.mockForkChoice.HeadLacksTargetShuffling = false
	data := t.targetShufflingAttestationData(slot, epoch)
	t.addTargetShufflingAncestors(data)
	return uint64(headCommittee[0]), data
}

func (t *attestationTestSuite) secondVote(data *solid.AttestationData) *solid.AttestationData {
	second := t.targetShufflingAttestationData(data.Slot, data.Target.Epoch)
	second.BeaconBlockRoot = common.Hash{0x82}
	t.mockForkChoice.Headers[second.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	return second
}

type voteResult struct {
	root common.Hash
	err  error
}

func (t *attestationTestSuite) queueVote(ctx context.Context, attester uint64, data *solid.AttestationData, results chan<- voteResult) {
	go func() {
		err := t.attService.ProcessMessage(ctx, common.NewUint64(1), &AttestationForGossip{
			SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		})
		results <- voteResult{root: data.BeaconBlockRoot, err: err}
	}()
}

func (t *attestationTestSuite) TestElectraAttestationSameEpochVotesInOneBatchAcceptOnlyOne() {
	for _, tc := range []struct {
		name       string
		batchFails bool
	}{
		{"batch verified", false}, {"entries verified after a failed batch", true},
	} {
		t.Run(tc.name, func() {
			attester, first := t.setupElectraVote()
			second := t.secondVote(first)
			blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, _, _ [][]byte) (bool, error) {
				return !tc.batchFails || len(signatures) == 1, nil
			})
			pooled := t.recordPooledRoots()
			service := t.attService.(*attestationService)
			votes := &attestedRootRecorder{ForkChoiceStorageMock: t.mockForkChoice}
			service.forkchoiceStore = votes
			service.enableFastConfirmation = true

			results := make(chan voteResult, 2)
			t.queueVote(context.Background(), attester, first, results)
			t.queueVote(context.Background(), attester, second, results)
			requireFlushVerifier(t.T(), service.batchSignatureVerifier, service.batchSignatureVerifier.attVerifyAndExecute, 2)

			var accepted []common.Hash
			ignored := 0
			for range 2 {
				r := <-results
				switch {
				case r.err == nil:
					accepted = append(accepted, r.root)
				case errors.Is(r.err, ErrIgnore) && errors.Is(r.err, ErrAttestationAlreadySeen):
					ignored++
				default:
					t.Require().NoError(r.err)
				}
			}
			t.Require().Len(accepted, 1, "a second vote of the validator for the target epoch must not be accepted")
			t.Require().Equal(1, ignored)
			t.Require().Equal(accepted, pooled())
			t.Require().Equal(accepted, votes.recorded())
		})
	}
}

func (t *attestationTestSuite) TestElectraAttestationCanceledWaiterDoesNotTakeTheClaim() {
	attester, first := t.setupElectraVote()
	second := t.secondVote(first)
	pooled := t.recordPooledRoots()
	verifier := t.attService.(*attestationService).batchSignatureVerifier

	canceledResult := make(chan voteResult, 1)
	ctx, cancel := context.WithCancel(context.Background())
	t.queueVote(ctx, attester, first, canceledResult)
	t.Require().Eventually(func() bool { return len(verifier.attVerifyAndExecute) == 1 }, 5*time.Second, time.Millisecond)
	liveResult := make(chan voteResult, 1)
	t.queueVote(context.Background(), attester, second, liveResult)
	t.Require().Eventually(func() bool { return len(verifier.attVerifyAndExecute) == 2 }, 5*time.Second, time.Millisecond)
	cancel()
	t.Require().ErrorIs((<-canceledResult).err, context.Canceled)
	requireFlushVerifier(t.T(), verifier, verifier.attVerifyAndExecute, 2)

	t.Require().NoError((<-liveResult).err)
	t.Require().Equal([]common.Hash{second.BeaconBlockRoot}, pooled())
}

func (t *attestationTestSuite) TestElectraAttestationWaiterCanceledDuringClaimTakesTheResult() {
	attester, data := t.setupElectraVote()
	pooled := t.recordPooledRoots()
	verifier := t.attService.(*attestationService).batchSignatureVerifier

	result := make(chan voteResult, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	t.queueVote(ctx, attester, data, result)
	t.Require().Eventually(func() bool { return len(verifier.attVerifyAndExecute) == 1 }, 5*time.Second, time.Millisecond)
	entry := <-verifier.attVerifyAndExecute
	claim := entry.Claim
	claiming, release := make(chan struct{}), make(chan struct{})
	entry.Claim = func() error {
		close(claiming)
		<-release
		return claim()
	}
	verifier.attVerifyAndExecute <- entry
	flushed := make(chan error, 1)
	go func() {
		flushed <- flushVerifier(verifier, verifier.attVerifyAndExecute)
	}()

	select {
	case <-claiming:
	case <-time.After(10 * time.Second):
		close(release)
		t.FailNow("the entry never reached its claim")
	}
	cancel()
	close(release)

	select {
	case r := <-result:
		t.Require().NoError(r.err)
	case <-time.After(10 * time.Second):
		t.FailNow("the waiter canceled during the claim did not return")
	}
	t.Require().NoError(<-flushed)
	t.Require().Equal([]common.Hash{data.BeaconBlockRoot}, pooled())
}

func (t *attestationTestSuite) TestElectraImmediateAttestationThatLosesTheClaimIsIgnored() {
	attester, data := t.setupElectraVote()
	pooled := t.recordPooledRoots()
	service := t.attService.(*attestationService)
	verifications := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		verifications++
		t.Require().True(service.validatorVotes.claim(attester, data.Target.Epoch))
		return true, nil
	})

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrAttestationAlreadySeen)
	t.Require().Equal(1, verifications)
	t.Require().Empty(pooled())
}

func (t *attestationTestSuite) TestElectraAttestationRejectsInvalidSignatureBeforeTargetShuffling() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	targetCalls := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		targetCalls++
		return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) { return false, nil })
	t.addTargetShufflingAncestors(data)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrInvalidBlsSignature)
	t.Require().NotErrorIs(err, ErrIgnore)
	t.Require().Zero(targetCalls)
}

func (t *attestationTestSuite) TestElectraAttestationAlreadySeenBeforeTargetShuffling() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	targetCalls := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		targetCalls++
		return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
	}
	t.addTargetShufflingAncestors(data)
	t.attService.(*attestationService).validatorVotes.claim(attester, epoch)
	// Since Electra the seen check runs first, before the propagation range check reads the clock.
	t.currentSlotCall.Times(0)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrAttestationAlreadySeen)
	t.Require().Zero(targetCalls)
}

func (t *attestationTestSuite) TestElectraAttestationClaimedBeforeTargetShufflingBuild() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	targetCalls := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		targetCalls++
		return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
	}
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	t.addTargetShufflingAncestors(data)
	// The clock is read after the early seen check, so a vote claimed here races past it and has to be
	// caught by the seen check that runs before the target state build.
	t.currentSlotCall.DoAndReturn(func() uint64 {
		t.Require().True(t.attService.(*attestationService).validatorVotes.claim(attester, epoch))
		return slot
	})

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrAttestationAlreadySeen)
	t.Require().Zero(blsCalls)
	t.Require().Zero(targetCalls)
}

func (t *attestationTestSuite) TestElectraAttestationRejectsNonMemberOfTargetCommittee() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(headCommittee)
	attester := uint64(headCommittee[0])
	targetCommittee := []uint32{uint32(validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee))}
	singleAttestation := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		t.Require().Equal(data.Target, target)
		t.Require().Equal(slot, gotSlot)
		t.Require().Equal(singleAttestation.CommitteeIndex, committeeIndex)
		return targetCommittee, headState.CommitteeCount(epoch), nil
	}
	t.addTargetShufflingAncestors(data)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: singleAttestation,
		ImmediateProcess:  true,
	})
	t.Require().ErrorContains(err, "attester is not a member of the committee")
	t.Require().NotErrorIs(err, ErrIgnore)
}

func (t *attestationTestSuite) TestElectraAttestationRejectsAttesterIndexAliasingCommitteeMember() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(headCommittee)
	t.mockForkChoice.HeadLacksTargetShuffling = false
	t.addTargetShufflingAncestors(data)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: 1<<32 + uint64(headCommittee[0]), Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorContains(err, "attester is not a member of the committee")
	t.Require().NotErrorIs(err, ErrIgnore)
}

func cachingTargetBeaconCommittee(committee []uint32, committeesPerSlot uint64, builds *int) func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
	cached := make(map[solid.Checkpoint]bool)
	return func(target solid.Checkpoint, _, _ uint64, claimBuild func() bool) ([]uint32, uint64, error) {
		if !cached[target] {
			if claimBuild != nil && !claimBuild() {
				return nil, 0, errors.New("target state build already claimed")
			}
			*builds++
			cached[target] = true
		}
		return committee, committeesPerSlot, nil
	}
}

func (t *attestationTestSuite) TestElectraAttestationBuildsUncachedTargetOncePerAttesterAndEpoch() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	t.ethClock.EXPECT().GetEpochAtSlot(slot).Return(epoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(slot).Times(1)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(headCommittee)
	attester := uint64(headCommittee[0])
	targetCommittee := []uint32{uint32(validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee))}
	builds := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = cachingTargetBeaconCommittee(targetCommittee, headState.CommitteeCount(epoch), &builds)
	first := t.targetShufflingAttestationData(slot, epoch)
	t.addTargetShufflingAncestors(first)
	second := t.targetShufflingAttestationData(slot, epoch)
	second.BeaconBlockRoot = common.Hash{0x83}
	second.Target.Root = common.Hash{0x84}
	t.mockForkChoice.Headers[second.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: second.Slot}
	t.mockForkChoice.AncestorFn = func(root common.Hash, gotSlot uint64) forkchoice.ForkChoiceNode {
		if root == second.BeaconBlockRoot && gotSlot == epoch*t.beaconConfig.SlotsPerEpoch {
			return forkchoice.ForkChoiceNode{Root: second.Target.Root}
		}
		return t.mockForkChoice.Ancestors[gotSlot]
	}

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: first},
		ImmediateProcess:  true,
	})
	t.Require().ErrorContains(err, "attester is not a member of the committee")
	t.Require().NotErrorIs(err, ErrIgnore)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: second},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().Equal(1, builds)
}

func (t *attestationTestSuite) TestElectraAttestationBuildsVotedBlockTargetBeforeRejectingMessageTarget() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	derivedRoot := common.Hash{0x82}
	var gotTarget solid.Checkpoint
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		gotTarget = target
		t.Require().Equal(slot, gotSlot)
		t.Require().Zero(committeeIndex)
		return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
	}
	t.addTargetShufflingAncestors(data)
	t.mockForkChoice.AncestorFn = func(root common.Hash, gotSlot uint64) forkchoice.ForkChoiceNode {
		if root == data.BeaconBlockRoot && gotSlot == epoch*t.beaconConfig.SlotsPerEpoch {
			return forkchoice.ForkChoiceNode{Root: derivedRoot}
		}
		return t.mockForkChoice.Ancestors[gotSlot]
	}

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().Equal(solid.Checkpoint{Epoch: epoch, Root: derivedRoot}, gotTarget)
	t.Require().ErrorContains(err, "invalid target block")
	t.Require().NotErrorIs(err, ErrIgnore)
}

func (t *attestationTestSuite) TestElectraAttestationRejectsNonMemberBeforeFinalizedAncestor() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	committee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), committee)
	singleAttestation := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		t.Require().Equal(data.Target, target)
		t.Require().Equal(slot, gotSlot)
		t.Require().Equal(singleAttestation.CommitteeIndex, committeeIndex)
		return committee, headState.CommitteeCount(epoch), nil
	}
	t.mockForkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	t.mockForkChoice.Ancestors[data.Target.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	finalized := solid.Checkpoint{Epoch: epoch - 1, Root: common.Hash{0x73}}
	t.mockForkChoice.FinalizedCheckpointVal = finalized
	t.mockForkChoice.Ancestors[finalized.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: common.Hash{0x74}}

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: singleAttestation,
		ImmediateProcess:  true,
	})
	t.Require().ErrorContains(err, "attester is not a member of the committee")
	t.Require().NotErrorIs(err, ErrIgnore)
}

func (t *attestationTestSuite) TestAttestationRejectsWrongTargetEpochBeforeFinalizedAncestor() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	data.Target.Epoch = epoch + 1
	t.currentSlotCall.AnyTimes()
	committee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		return committee, headState.CommitteeCount(epoch), nil
	}
	t.mockForkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	t.mockForkChoice.Ancestors[data.Target.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: data.Target.Root}
	finalized := solid.Checkpoint{Epoch: epoch - 1, Root: common.Hash{0x73}}
	t.mockForkChoice.FinalizedCheckpointVal = finalized
	t.mockForkChoice.Ancestors[finalized.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: common.Hash{0x74}}

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{AttesterIndex: uint64(committee[0]), Data: data},
	})
	t.Require().EqualError(err, "epoch mismatch")
}

func TestAttestationTargetEpoch(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.ElectraVersion, clparams.GloasVersion} {
		cfg := forkBoundaryConfig(version)
		head := state.New(&cfg)
		require.NoError(t, head.SetSlot(mockSlot))
		sd := synced_data.NewSyncedDataManager(&cfg, true)
		require.NoError(t, sd.OnOwnedHeadStateWithBlockRoot(head, common.Hash{1}))
		clock := clockAtSlot(&cfg, mockSlot+cfg.SlotsPerEpoch, 0)
		digest, err := clock.ComputeForkDigest(mockEpoch)
		require.NoError(t, err)

		for _, tc := range []struct {
			name      string
			target    uint64
			known     bool
			immediate bool
			queued    int
			reject    bool
		}{
			{name: "unknown block, matching previous epoch", target: mockEpoch, queued: 1},
			{name: "unknown block, target too old", target: mockEpoch - 1},
			{name: "unknown block, target matches clock but not slot", target: mockEpoch + 1},
			{name: "known block, target too old", target: mockEpoch - 1, known: true, reject: true},
			{name: "API unknown block, matching target", target: mockEpoch, immediate: true},
			{name: "API unknown block, wrong target", target: mockEpoch + 1, immediate: true, reject: true},
			{name: "API known block, wrong target", target: mockEpoch + 1, known: true, immediate: true, reject: true},
		} {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				fc := &mock_services.ForkChoiceStorageMock{HeadLacksTargetShuffling: true}
				if tc.known {
					fc.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{attData.BeaconBlockRoot: {Slot: mockSlot}}
				}
				svc := NewAttestationService(cancelledContext(t), fc, nil, clock, sd, &cfg,
					aggregateTestNetworkConfig, nil, nil, false).(*attestationService)
				vote := att.Copy()
				vote.Data.CommitteeIndex = 0
				vote.Data.Target.Epoch = tc.target
				msg := &AttestationForGossip{ImmediateProcess: tc.immediate, TopicForkDigest: &digest}
				if version >= clparams.ElectraVersion {
					msg.SingleAttestation = &solid.SingleAttestation{AttesterIndex: 1, Data: vote.Data}
				} else {
					msg.Attestation = vote
				}
				subnet := common.NewUint64(1)
				if tc.immediate {
					subnet = nil
				}

				err := svc.ProcessMessage(t.Context(), subnet, msg)
				require.Equal(t, tc.queued, svc.awaitingBlock.replays)
				require.Len(t, svc.awaitingBlock.byRoot, tc.queued)
				if tc.queued != 0 {
					require.Contains(t, svc.awaitingBlock.byRoot, vote.Data.BeaconBlockRoot)
				}
				if tc.reject {
					require.EqualError(t, err, "epoch mismatch")
					return
				}
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorIs(t, err, ErrBlockNotSeen)
				require.ErrorContains(t, err, vote.Data.BeaconBlockRoot.String())
			})
		}
	}
}

func TestAttestationWrongTargetEpochPrecedence(t *testing.T) {
	cfg := forkBoundaryConfig(clparams.ElectraVersion)
	head := state.New(&cfg)
	require.NoError(t, head.SetSlot(mockSlot))
	sd := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, sd.OnOwnedHeadStateWithBlockRoot(head, common.Hash{1}))
	root := attData.BeaconBlockRoot
	beyondHorizon := mockSlot + 2*cfg.SlotsPerEpoch
	known := &mock_services.ForkChoiceStorageMock{
		Headers:                  map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: mockSlot}},
		HighestSeenVal:           beyondHorizon,
		HeadLacksTargetShuffling: true,
	}
	processWith := func(t *testing.T, sd synced_data.SyncedData, fc forkchoice.ForkChoiceStorage, slot, now uint64, seen bool, index uint64) error {
		t.Helper()
		svc := NewAttestationService(cancelledContext(t), fc, nil, clockAtSlot(&cfg, now, 0), sd, &cfg,
			aggregateTestNetworkConfig, nil, nil, false).(*attestationService)
		data := *attData
		data.Slot = slot
		data.CommitteeIndex = index
		data.Target.Epoch = slot/cfg.SlotsPerEpoch + 1
		if seen {
			require.True(t, svc.validatorVotes.claim(1, data.Target.Epoch))
		}
		msg := &AttestationForGossip{SingleAttestation: &solid.SingleAttestation{AttesterIndex: 1, Data: &data}}
		err := svc.ProcessMessage(t.Context(), common.NewUint64(1), msg)
		require.Empty(t, svc.awaitingBlock.byRoot)
		return err
	}
	process := func(t *testing.T, fc forkchoice.ForkChoiceStorage, slot, now uint64, seen bool, index uint64) error {
		t.Helper()
		return processWith(t, sd, fc, slot, now, seen, index)
	}
	invalidPayload := &mock_services.ForkChoiceStorageMock{
		HighestSeenVal:         beyondHorizon,
		InvalidBlocks:          map[common.Hash]struct{}{root: {}},
		PayloadStatusByRootMap: map[common.Hash]execution_client.PayloadStatus{root: execution_client.PayloadStatusInvalidated},
	}

	t.Run("without a head state", func(t *testing.T) {
		noHead := synced_data.NewSyncedDataManager(&cfg, true)
		for name, fc := range map[string]forkchoice.ForkChoiceStorage{"known block": known, "invalid payload": invalidPayload} {
			require.EqualError(t, processWith(t, noHead, fc, mockSlot, mockSlot, false, 0), "epoch mismatch", name)
		}
		unknown := &mock_services.ForkChoiceStorageMock{}
		require.EqualError(t, processWith(t, noHead, unknown, mockSlot, mockSlot, false, 1), "committee index must be 0")
		require.ErrorIs(t, processWith(t, noHead, unknown, mockSlot, mockSlot, false, 0), ErrBlockNotSeen)
	})
	t.Run("known block beyond head horizon", func(t *testing.T) {
		require.EqualError(t, process(t, known, beyondHorizon, beyondHorizon, false, 0), "epoch mismatch")
	})
	t.Run("invalid payload without header beyond head horizon", func(t *testing.T) {
		require.EqualError(t, process(t, invalidPayload, beyondHorizon, beyondHorizon, false, 0), "epoch mismatch")
	})
	t.Run("unknown block, invalid data index beyond head horizon", func(t *testing.T) {
		fc := &mock_services.ForkChoiceStorageMock{HighestSeenVal: beyondHorizon}
		require.EqualError(t, process(t, fc, beyondHorizon, beyondHorizon, false, 1), "committee index must be 0")
	})
	t.Run("known block outside slot window", func(t *testing.T) {
		err := process(t, known, mockSlot, beyondHorizon+1, false, 0)
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "not in propagation range")
	})
	t.Run("known block, vote already seen", func(t *testing.T) {
		err := process(t, known, mockSlot, mockSlot, true, 0)
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorIs(t, err, ErrAttestationAlreadySeen)
	})
}

// data.index and MAX_COMMITTEES_PER_SLOT need no beacon state, so a vote that breaks them is rejected before the
// slot window and the head state can ignore it.
func TestAttestationIndexRejectsBeforeIgnores(t *testing.T) {
	const (
		inWindow = iota
		tooOld
		fromFuture
		beyondHeadHorizon
		noHeadState
	)
	const (
		limit             = 4
		aboveLimit        = 1 << 63
		nonZeroDataIndex  = "committee index must be 0"
		dataIndexTooHigh  = "attestation data index must be less than 2"
		committeeTooHigh  = "committee index out of range"
		outsideSlotWindow = "not in propagation range"
		noTargetAncestor  = "target block ancestor is unknown"
	)
	alreadySeen, blockNotSeen := ErrAttestationAlreadySeen.Error(), ErrBlockNotSeen.Error()
	type testCase struct {
		name         string
		when         int
		committee    uint64
		dataIndex    uint64 // the committee index is in this field before Electra
		wrongTarget  bool
		unknownBlock bool
		badPayload   bool // no header, recorded as invalid by the execution client
		lateBlock    bool // imported while the service reads the head state
		seen         bool
		api          bool
		queued       int
		reject       string
		ignore       string
	}
	for version, cases := range map[clparams.StateVersion][]testCase{
		clparams.DenebVersion: {
			{name: "too old, index at the limit", when: tooOld, dataIndex: limit, reject: committeeTooHigh},
		},
		clparams.ElectraVersion: {
			{name: "too old, committee below the limit", when: tooOld, committee: limit - 1, ignore: outsideSlotWindow},
			{name: "too old, committee above the limit, unknown block", when: tooOld, committee: aboveLimit, unknownBlock: true, ignore: outsideSlotWindow},
			{name: "too old, committee at the limit, invalid payload", when: tooOld, committee: limit, unknownBlock: true, badPayload: true, ignore: outsideSlotWindow},
			{name: "too old, committee above the limit, vote already seen", when: tooOld, committee: aboveLimit, seen: true, ignore: alreadySeen},
			{name: "too old, data index 1, vote already seen", when: tooOld, dataIndex: 1, seen: true, ignore: alreadySeen},
			{name: "in window, committee at the limit, unknown block", when: inWindow, committee: limit, unknownBlock: true, queued: 1, ignore: blockNotSeen},
			{name: "API, in window, committee at the limit, unknown block", when: inWindow, committee: limit, unknownBlock: true, api: true, ignore: blockNotSeen},
			{name: "in window, committee below the limit, late block", when: inWindow, committee: limit - 1, lateBlock: true, ignore: noTargetAncestor},
			{name: "too old, committee above the limit", when: tooOld, committee: aboveLimit, reject: committeeTooHigh},
			{name: "from the future, committee at the limit", when: fromFuture, committee: limit, reject: committeeTooHigh},
			{name: "beyond head horizon, committee at the limit", when: beyondHeadHorizon, committee: limit, reject: committeeTooHigh},
			{name: "no head state, committee at the limit", when: noHeadState, committee: limit, reject: committeeTooHigh},
			{name: "too old, committee at the limit, wrong target", when: tooOld, committee: limit, wrongTarget: true, reject: committeeTooHigh},
			{name: "API, too old, committee at the limit", when: tooOld, committee: limit, api: true, reject: committeeTooHigh},
			{name: "in window, committee at the limit, late block", when: inWindow, committee: limit, lateBlock: true, reject: committeeTooHigh},
			{name: "API, in window, committee above the limit, late block", when: inWindow, committee: aboveLimit, lateBlock: true, api: true, reject: committeeTooHigh},
			{name: "from the future, data index 1", when: fromFuture, dataIndex: 1, reject: nonZeroDataIndex},
			{name: "too old, large data index, unknown block", when: tooOld, dataIndex: aboveLimit, unknownBlock: true, reject: nonZeroDataIndex},
			{name: "too old, data index 1, wrong target", when: tooOld, dataIndex: 1, wrongTarget: true, reject: nonZeroDataIndex},
			{name: "API, beyond head horizon, data index 1", when: beyondHeadHorizon, dataIndex: 1, api: true, reject: nonZeroDataIndex},
			{name: "API, no head state, data index 1", when: noHeadState, dataIndex: 1, api: true, reject: nonZeroDataIndex},
		},
		clparams.FuluVersion: {
			{name: "too old, committee at the limit", when: tooOld, committee: limit, reject: committeeTooHigh},
			{name: "too old, data index 1", when: tooOld, dataIndex: 1, reject: nonZeroDataIndex},
		},
		clparams.GloasVersion: {
			{name: "too old, data index 1", when: tooOld, dataIndex: 1, ignore: outsideSlotWindow},
			{name: "from the future, data index 1", when: fromFuture, dataIndex: 1, ignore: outsideSlotWindow},
			{name: "too old, data index 1, wrong target", when: tooOld, dataIndex: 1, wrongTarget: true, ignore: outsideSlotWindow},
			{name: "too old, data index 3, vote already seen", when: tooOld, dataIndex: 3, seen: true, ignore: alreadySeen},
			{name: "too old, committee at the limit, data index 1", when: tooOld, committee: limit, dataIndex: 1, reject: committeeTooHigh},
			{name: "too old, data index 2", when: tooOld, dataIndex: 2, reject: dataIndexTooHigh},
			{name: "from the future, large data index", when: fromFuture, dataIndex: aboveLimit, reject: dataIndexTooHigh},
		},
	} {
		cfg := forkBoundaryConfig(version)
		cfg.MaxCommitteesPerSlot = limit
		head := state.New(&cfg)
		require.NoError(t, head.SetSlot(mockSlot))
		withHead := synced_data.NewSyncedDataManager(&cfg, true)
		require.NoError(t, withHead.OnOwnedHeadStateWithBlockRoot(head, common.Hash{1}))

		for _, tc := range cases {
			t.Run(version.String()+"/"+tc.name, func(t *testing.T) {
				data := *attData
				data.CommitteeIndex = tc.dataIndex
				now, sd := mockSlot, synced_data.SyncedData(withHead)
				switch tc.when {
				case tooOld:
					now += 3 * cfg.SlotsPerEpoch
				case fromFuture:
					now -= cfg.SlotsPerEpoch
				case beyondHeadHorizon:
					now += 2 * cfg.SlotsPerEpoch
					data.Slot = now
					data.Target.Epoch = now / cfg.SlotsPerEpoch
				case noHeadState:
					sd = synced_data.NewSyncedDataManager(&cfg, true)
				}
				if tc.wrongTarget {
					data.Target.Epoch-- // the epoch of the previous fork
				}
				mock := &mock_services.ForkChoiceStorageMock{HighestSeenVal: now, HeadLacksTargetShuffling: true}
				if !tc.unknownBlock {
					mock.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{data.BeaconBlockRoot: {Slot: data.Slot}}
				}
				if tc.badPayload {
					mock.InvalidBlocks = map[common.Hash]struct{}{data.BeaconBlockRoot: {}}
					mock.PayloadStatusByRootMap = map[common.Hash]execution_client.PayloadStatus{data.BeaconBlockRoot: execution_client.PayloadStatusInvalidated}
				}
				late := &headViewArrivalForkChoice{lateBlockForkChoice: &lateBlockForkChoice{ForkChoiceStorageMock: mock, root: data.BeaconBlockRoot}}
				var fc forkchoice.ForkChoiceStorage = mock
				if tc.lateBlock {
					fc = late
				}
				clock := clockAtSlot(&cfg, now, 0)
				svc := NewAttestationService(cancelledContext(t), fc, nil, clock, sd, &cfg,
					aggregateTestNetworkConfig, nil, nil, false).(*attestationService)
				if tc.seen {
					require.True(t, svc.validatorVotes.claim(1, data.Target.Epoch))
				}
				digest, err := clock.ComputeForkDigest(data.Slot / cfg.SlotsPerEpoch)
				require.NoError(t, err)
				msg := &AttestationForGossip{ImmediateProcess: tc.api, TopicForkDigest: &digest}
				if version >= clparams.ElectraVersion {
					msg.SingleAttestation = &solid.SingleAttestation{CommitteeIndex: tc.committee, AttesterIndex: 1, Data: &data}
				} else {
					msg.Attestation = &solid.Attestation{AggregationBits: att.AggregationBits, Data: &data}
				}
				subnet := common.NewUint64(1)
				if tc.api {
					subnet = nil
				}

				err = svc.ProcessMessage(t.Context(), subnet, msg)

				require.Len(t, svc.awaitingBlock.byRoot, tc.queued)
				require.Equal(t, tc.queued, svc.awaitingBlock.replays)
				require.Equal(t, tc.seen, svc.validatorVotes.seen(1, data.Target.Epoch))
				require.Equal(t, tc.lateBlock, late.arrived.Load())
				require.Equal(t, tc.lateBlock && tc.reject == "", late.committeeComputed)
				for _, sentinel := range []error{ErrAttestationAlreadySeen, ErrBlockNotSeen} {
					require.Equal(t, tc.ignore == sentinel.Error(), errors.Is(err, sentinel), sentinel)
				}
				if tc.reject != "" {
					require.ErrorContains(t, err, tc.reject)
					require.False(t, serviceinterface.IsIgnore(err), err)
					return
				}
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorContains(t, err, tc.ignore)
			})
		}
	}
}

func (t *attestationTestSuite) TestAttestationForUnseenBlockIsIgnoredBeforeCommitteeChecks() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	t.mockForkChoice.HeadLacksTargetShuffling = false

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrBlockNotSeen)
}

func (t *attestationTestSuite) TestAttestationForFailedBlockIsRejectedOutsideTheSlotWindow() {
	_, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	t.currentSlotCall.Times(0)
	t.latestSlot = slot - 1
	data := t.targetShufflingAttestationData(slot, epoch)
	t.mockForkChoice.InvalidBlocks = map[common.Hash]struct{}{data.BeaconBlockRoot: {}}

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{Data: data},
	})
	t.Require().ErrorContains(err, "failed validation")
	t.Require().NotErrorIs(err, ErrIgnore)
}

type forkChoiceWithFailedMark struct {
	*mock_services.ForkChoiceStorageMock
	failed bool
}

func (f *forkChoiceWithFailedMark) FailedStateTransition(common.Hash) bool { return f.failed }

func (f *forkChoiceWithFailedMark) HighestSeen() uint64 {
	f.failed = true
	return f.ForkChoiceStorageMock.HighestSeen()
}

func (t *attestationTestSuite) TestAttestationForImportedBlockWithAnOldFailedMarkIsNotRejected() {
	_, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	t.mockForkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: slot}
	service := t.attService.(*attestationService)
	service.forkchoiceStore = &forkChoiceWithFailedMark{t.mockForkChoice, true}

	err := service.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{Data: data},
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorContains(err, "target block ancestor is unknown")
}

func (t *attestationTestSuite) TestAttestationForBlockThatFailsDuringTheHeadReadIsRejected() {
	_, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	service := t.attService.(*attestationService)
	service.forkchoiceStore = &forkChoiceWithFailedMark{t.mockForkChoice, false}

	err := service.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{Data: data},
	})
	t.Require().ErrorContains(err, "failed validation")
	t.Require().NotErrorIs(err, ErrIgnore)
}

func (t *attestationTestSuite) TestAttestationForBlockWithInvalidPayloadIsIgnored() {
	_, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	t.mockForkChoice.InvalidBlocks = map[common.Hash]struct{}{data.BeaconBlockRoot: {}}
	t.mockForkChoice.PayloadStatusByRootMap = map[common.Hash]execution_client.PayloadStatus{data.BeaconBlockRoot: execution_client.PayloadStatusInvalidated}

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{Data: data},
	})
	t.Require().ErrorIs(err, ErrIgnore)
	queue := t.attService.(*attestationService).awaitingBlock
	queue.mu.Lock()
	defer queue.mu.Unlock()
	t.Require().Zero(queue.replays)
	t.Require().Empty(queue.byRoot)
}

func (t *attestationTestSuite) TestAttestationForUnseenBlockWithNilSubnetIsIgnored() {
	_, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	var err error
	t.Require().NotPanics(func() {
		err = t.attService.ProcessMessage(context.Background(), nil, &AttestationForGossip{
			SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, Data: data},
		})
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrBlockNotSeen)
}

func (t *attestationTestSuite) TestAttestationIgnoresUnknownVotedBlockTargetAncestor() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	singleAttestation := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
	targetCalls := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		targetCalls++
		t.Require().Equal(data.Target, target)
		t.Require().Equal(slot, gotSlot)
		t.Require().Equal(singleAttestation.CommitteeIndex, committeeIndex)
		return nil, 0, errors.New("target state unavailable")
	}
	t.addTargetShufflingAncestors(data)
	delete(t.mockForkChoice.Ancestors, data.Target.Epoch*t.beaconConfig.SlotsPerEpoch)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: singleAttestation,
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().Equal([]int{0, 0}, []int{blsCalls, targetCalls})
}

func (t *attestationTestSuite) TestAttestationIgnoresUnavailableTargetCheckpointState() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	singleAttestation := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
	targetCalls := 0
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		targetCalls++
		t.Require().Equal(data.Target, target)
		t.Require().Equal(slot, gotSlot)
		t.Require().Equal(singleAttestation.CommitteeIndex, committeeIndex)
		return nil, 0, errors.New("target state unavailable")
	}
	t.addTargetShufflingAncestors(data)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: singleAttestation,
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().Equal([]int{1, 1}, []int{blsCalls, targetCalls})
}

func (t *attestationTestSuite) TestAttestationKeepsHeadShufflingFastPath() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	blsCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		blsCalls++
		return true, nil
	})
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.mockForkChoice.HeadLacksTargetShuffling = false
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		t.T().Fatal("target committee lookup used on the head fast path")
		return nil, 0, nil
	}
	t.addTargetShufflingAncestors(data)
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: uint64(headCommittee[0]), Data: data},
		ImmediateProcess:  true,
	})
	t.Require().NoError(err)
	t.Require().Equal(1, blsCalls)
	t.Require().Equal(int64(2), t.mockForkChoice.AncestorCalls.Load())
}

func (t *attestationTestSuite) TestElectraAttestationAlreadySeenBeforeTargetAncestor() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.ElectraVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	committee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(committee)
	t.mockForkChoice.HeadLacksTargetShuffling = false
	finalized := solid.Checkpoint{Epoch: epoch - 1, Root: common.Hash{0x73}}
	t.mockForkChoice.Headers[data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: data.Slot}
	t.mockForkChoice.Ancestors[finalized.Epoch*t.beaconConfig.SlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: finalized.Root}
	t.mockForkChoice.FinalizedCheckpointVal = finalized
	attester := uint64(committee[0])
	t.attService.(*attestationService).validatorVotes.claim(attester, epoch)
	// Since Electra the seen check runs first, before the propagation range check reads the clock.
	t.currentSlotCall.Times(0)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
		ImmediateProcess:  true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrAttestationAlreadySeen)
}

func (t *attestationTestSuite) TestPreElectraAttestationUsesTargetCommitteeMember() {
	headState, slot, epoch := t.setupTargetShufflingAttestation(clparams.DenebVersion)
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	t.mockForkChoice.TargetBeaconCommitteeFn = func(target solid.Checkpoint, gotSlot, committeeIndex uint64, _ func() bool) ([]uint32, uint64, error) {
		t.Require().Equal(data.Target, target)
		t.Require().Equal(slot, gotSlot)
		t.Require().Equal(data.CommitteeIndex, committeeIndex)
		return []uint32{uint32(attester)}, headState.CommitteeCount(epoch), nil
	}
	t.addTargetShufflingAncestors(data)
	wantPubkey, err := headState.ValidatorPublicKey(int(attester))
	t.Require().NoError(err)
	var gotPubkey []byte
	blsVerifyMultipleSignatures = withoutDecompressed(func(_ [][]byte, _ [][]byte, pks [][]byte) (bool, error) {
		gotPubkey = append([]byte(nil), pks[0]...)
		return true, nil
	})
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation: &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes([]byte{0b11}, 2048),
			Data:            data,
		},
		ImmediateProcess: true,
	})
	t.Require().NoError(err)
	t.Require().Equal(wantPubkey, gotPubkey)
}

// The pool endpoint publishes to the subnet the validation derived, so a locally submitted attestation
// must get the subnet of the target committee count, not of the head state's count.
func (t *attestationTestSuite) TestAttestationForPublishingDerivesTargetSubnet() {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.ElectraVersion} {
		t.Run(version.String(), func() {
			t.assertPublishingSubnetUsesTargetCount(version)
		})
	}
}

func (t *attestationTestSuite) assertPublishingSubnetUsesTargetCount(version clparams.StateVersion) {
	const attestationSubnetCount = 64
	headState, slot, epoch := t.setupTargetShufflingAttestationAt(version, 1)
	t.Require().NotZero(slot % t.beaconConfig.SlotsPerEpoch)
	t.attService.(*attestationService).netCfg.AttestationSubnetCount = attestationSubnetCount
	var countUsed uint64
	computeSubnetForAttestation = func(committeePerSlot, slot, committeeIndex, slotsPerEpoch, attSubnetCount uint64) uint64 {
		countUsed = committeePerSlot
		return subnets.ComputeSubnetForAttestation(committeePerSlot, slot, committeeIndex, slotsPerEpoch, attSubnetCount)
	}
	data := t.targetShufflingAttestationData(slot, epoch)
	headCommittee, err := headState.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	attester := validatorOutsideCommittee(t.T(), headState.ValidatorLength(), headCommittee)
	headCount := headState.CommitteeCount(epoch)
	targetCount := headCount + 1
	t.mockForkChoice.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
		return []uint32{uint32(attester)}, targetCount, nil
	}
	t.addTargetShufflingAncestors(data)
	slotsPerEpoch := t.beaconConfig.SlotsPerEpoch
	wantSubnet := subnets.ComputeSubnetForAttestation(targetCount, slot, 0, slotsPerEpoch, attestationSubnetCount)
	headSubnet := subnets.ComputeSubnetForAttestation(headCount, slot, 0, slotsPerEpoch, attestationSubnetCount)
	t.Require().NotZero(wantSubnet)
	t.Require().NotEqual(headSubnet, wantSubnet)
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	msg := &AttestationForGossip{ImmediateProcess: true}
	if version >= clparams.ElectraVersion {
		msg.SingleAttestation = &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data}
	} else {
		msg.Attestation = &solid.Attestation{AggregationBits: solid.BitlistFromBytes([]byte{0b11}, 2048), Data: data}
	}
	gossipMessage := *msg
	gossipMessage.ImmediateProcess = false
	t.ethClock.EXPECT().GetEpochAtSlot(slot).Return(epoch)
	t.ethClock.EXPECT().GetCurrentSlot().Return(slot)
	ctx, cancel := context.WithTimeout(t.T().Context(), time.Second)
	defer cancel()
	t.Require().ErrorContains(t.attService.ProcessMessage(ctx, nil, &gossipMessage), "wrong subnet")

	t.Require().NoError(t.attService.ProcessMessage(context.Background(), nil, msg))
	t.Require().Equal(targetCount, countUsed)
	t.Require().NotEqual(headCount, countUsed)
	t.Require().Equal(wantSubnet, msg.SubnetID)
}

func (t *attestationTestSuite) TestAttestationProcessMessageAllowsNextEpochWhenClockHasReachedIt() {
	nextEpochSlot := mockSlot + mockSlotsPerEpoch
	nextEpoch := mockEpoch + 1
	nextEpochAttData := *attData
	nextEpochAttData.Slot = nextEpochSlot
	nextEpochAttData.Source.Epoch = mockEpoch
	nextEpochAttData.Target.Epoch = nextEpoch
	nextEpochAtt := *att
	nextEpochAtt.Data = &nextEpochAttData

	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	t.ethClock.EXPECT().GetEpochAtSlot(nextEpochSlot).Return(nextEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(nextEpochSlot).Times(1)
	t.mockForkChoice.HighestSeenVal = mockSlot
	computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
		return [32]byte{}, nil
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
		return true, nil
	})
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		nextEpochAttData.BeaconBlockRoot: {},
	}
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		nextEpoch * mockSlotsPerEpoch:                 {Root: nextEpochAttData.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(&nextEpochAtt, gomock.Any()).Return(nil).Times(1)

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &nextEpochAtt,
		ImmediateProcess: true,
	})
	time.Sleep(time.Millisecond * 60)

	t.Require().NoError(err)
}

func (t *attestationTestSuite) TestAttestationProcessMessageWidensEpochRangeForLagAndStall() {
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
		return true, nil
	})

	secondEpoch := mockEpoch + 2
	secondEpochSlot := secondEpoch * mockSlotsPerEpoch
	secondEpochAttData := *attData
	secondEpochAttData.Slot = secondEpochSlot
	secondEpochAttData.Target.Epoch = secondEpoch
	secondEpochAtt := *att
	secondEpochAtt.Data = &secondEpochAttData

	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		secondEpochAttData.BeaconBlockRoot: {},
	}
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		secondEpochSlot: {Root: secondEpochAttData.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(&secondEpochAtt, gomock.Any()).Return(nil).Times(1)

	t.ethClock.EXPECT().GetEpochAtSlot(secondEpochSlot).Return(secondEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(secondEpochSlot).Times(1)
	t.mockForkChoice.HighestSeenVal = mockSlot
	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &secondEpochAtt,
		ImmediateProcess: true,
	})
	t.Require().NoError(err)
	t.Eventually(t.gomockCtrl.Satisfied, time.Second, time.Millisecond)

	thirdEpoch := mockEpoch + 3
	thirdEpochSlot := thirdEpoch * mockSlotsPerEpoch
	thirdEpochAttData := secondEpochAttData
	thirdEpochAttData.Slot = thirdEpochSlot
	thirdEpochAttData.Target.Epoch = thirdEpoch
	thirdEpochAtt := *att
	thirdEpochAtt.Data = &thirdEpochAttData

	t.mockForkChoice.Ancestors[thirdEpochSlot] = forkchoice.ForkChoiceNode{Root: thirdEpochAttData.Target.Root}
	t.aggregationPool.EXPECT().AddVerifiedAttestation(&thirdEpochAtt, gomock.Any()).Return(nil).Times(1)
	t.ethClock.EXPECT().GetEpochAtSlot(thirdEpochSlot).Return(thirdEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(thirdEpochSlot).Times(1)
	t.mockForkChoice.HighestSeenVal = mockSlot
	t.mockForkChoice.StallObservedVal = true
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &thirdEpochAtt,
		ImmediateProcess: true,
	})
	t.Require().NoError(err)

	// Without the stall signal, a block seen past the head slot still caps the range at head epoch + 1.
	t.mockForkChoice.StallObservedVal = false
	t.ethClock.EXPECT().GetEpochAtSlot(secondEpochSlot).Return(secondEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(secondEpochSlot).Times(1)
	t.mockForkChoice.HighestSeenVal = mockSlot + 1
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &secondEpochAtt,
		ImmediateProcess: true,
	})
	t.Require().Error(err)
	t.Require().Contains(err.Error(), "too far from attestation epoch")

	// A submission that skips the gossip gate must not widen the range for a published state that is not the
	// selected head.
	t.mockForkChoice.StallObservedVal = true
	t.syncedData.(*synced_data.SyncedDataManager).OnSelectedHead(common.Hash{0xde, 0xad}, t.syncedData.HeadSlot())
	t.ethClock.EXPECT().GetEpochAtSlot(secondEpochSlot).Return(secondEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(secondEpochSlot).Times(1)
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &secondEpochAtt,
		ImmediateProcess: true,
	})
	t.Require().Error(err)
	t.Require().Contains(err.Error(), "too far from attestation epoch")

	// An orphaned block keeps HighestSeen above the head slot for the whole stall; the selected head still widens
	// the range up to the horizon.
	t.syncedData.(*synced_data.SyncedDataManager).OnSelectedHead(t.syncedData.HeadRoot(), t.syncedData.HeadSlot())
	orphanAtt := *att
	orphanAtt.Data = &secondEpochAttData
	orphanAtt.AggregationBits = solid.BitlistFromBytes([]byte{0b00000010, 1}, 2048)
	t.ethClock.EXPECT().GetEpochAtSlot(secondEpochSlot).Return(secondEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(secondEpochSlot).Times(1)
	t.aggregationPool.EXPECT().AddVerifiedAttestation(&orphanAtt, gomock.Any()).Return(nil).Times(1)
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &orphanAtt,
		ImmediateProcess: true,
	})
	t.Require().NoError(err)
}

// The head state can still carry the previous fork when the attestation targets the first epoch of a new one.
func (t *attestationTestSuite) TestAttestationSignatureDomainUsesTargetEpochForkVersion() {
	t.beaconConfig.DenebForkVersion = 0x04000099 // the fork scheduled for mockEpoch under this config
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
	var gotDomain []byte
	computeSigningRoot = func(_ ssz.HashableSSZ, domain []byte) ([32]byte, error) {
		gotDomain = domain
		return [32]byte{}, nil
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
		return true, nil
	})
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		att.Data.BeaconBlockRoot: {},
	}
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		mockEpoch * mockSlotsPerEpoch:                 {Root: att.Data.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(nil).Times(1)

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: true,
	})
	time.Sleep(time.Millisecond * 60)
	t.Require().NoError(err)

	var genesisValidatorsRoot common.Hash
	t.Require().NoError(t.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		genesisValidatorsRoot = headState.GenesisValidatorsRoot()
		return nil
	}))
	want, err := fork.ComputeDomain(t.beaconConfig.DomainBeaconAttester[:], utils.Uint32ToBytes4(0x04000099), genesisValidatorsRoot)
	t.Require().NoError(err)
	t.Require().Equal(want, gotDomain)
}

// The per-validator seen slot must be claimed only once the signature has been
// verified, otherwise anyone can name a real committee member and censor that
// validator's genuine attestation for the rest of the epoch at no cost.
func (t *attestationTestSuite) TestAttestationSeenOnlyAfterSignatureVerification() {
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
		return [32]byte{}, nil
	}
	signatureValid := false
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
		return signatureValid, nil
	})
	t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).AnyTimes()
	t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).AnyTimes()
	t.mockForkChoice.HighestSeenVal = mockSlot

	// The block is known, so validation reaches signature verification.
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		attData.BeaconBlockRoot: {},
	}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		mockEpoch * mockSlotsPerEpoch:                 {Root: attData.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(nil).Times(1)

	// An invalid signature must not consume the validator's slot.
	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: true,
	})
	t.Require().Error(err)

	// The validator's genuine attestation must still be accepted.
	signatureValid = true
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: true,
	})
	t.Require().NoError(err)

	// ...and having been verified, it now holds the slot against a duplicate.
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: true,
	})
	t.Require().ErrorIs(err, ErrIgnore)
	t.Require().ErrorIs(err, ErrAttestationAlreadySeen)
}

// Copies of one vote can pass the seen check before either is verified, for example one over
// REST and one from gossip. Only the first to be verified may reach the pool and the event stream.
func (t *attestationTestSuite) TestVerifiedAttestationIsClaimedOnce() {
	const callers = 8
	attester, data := t.setupElectraVote()
	var atVerification sync.WaitGroup
	atVerification.Add(callers)
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		atVerification.Done()
		atVerification.Wait()
		return true, nil
	})
	pooled := t.recordPooledRoots()
	events := make(chan *beaconevents.EventStream, 16)
	sub := t.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
				SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: data},
				ImmediateProcess:  true,
			})
			if err == nil {
				accepted.Add(1)
				return
			}
			t.ErrorIs(err, ErrIgnore)
			t.ErrorIs(err, ErrAttestationAlreadySeen)
		})
	}
	wg.Wait()

	t.Equal(int32(1), accepted.Load())
	t.Len(pooled(), 1)
	t.Len(events, 1)
}

// A pool error other than an already held vote does not make the attestation invalid.
func (t *attestationTestSuite) TestAttestationEventEmittedWhenPoolRejectsVote() {
	service := t.attService.(*attestationService)
	t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(errors.New("pool error")).Times(1)
	events := make(chan *beaconevents.EventStream, 4)
	sub := t.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()

	service.onVerifiedAttestation(att, &AttestationForGossip{Attestation: att}, nil)

	t.Len(events, 1)
}

// A vote of a member the pool already counts for other data is equivocation that gossip can carry, so
// it is not logged as a warning, and its attestation event is still emitted.
func (t *attestationTestSuite) TestAttestationOfACountedMemberIsNotAWarning() {
	service := t.attService.(*attestationService)
	t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(aggregation.ErrVoterAlreadyCounted).Times(1)
	events := make(chan *beaconevents.EventStream, 4)
	sub := t.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()
	var output bytes.Buffer
	previous := erigonlog.Root().GetHandler()
	erigonlog.Root().SetHandler(erigonlog.LvlFilterHandler(erigonlog.LvlWarn, erigonlog.StreamHandler(&output, erigonlog.LogfmtFormat())))
	defer erigonlog.Root().SetHandler(previous)

	service.onVerifiedAttestation(att, &AttestationForGossip{Attestation: att}, nil)

	t.Len(events, 1)
	t.Empty(output.String())
}

// The attestation event reports every verified attestation, whether or not the
// aggregation pool already holds its vote.
func (t *attestationTestSuite) TestAttestationEventEmittedWhenPoolAlreadyHasVote() {
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures [][]byte, signRoots [][]byte, pks [][]byte) (bool, error) {
		return true, nil
	})
	t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).AnyTimes()
	t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).AnyTimes()
	t.mockForkChoice.HighestSeenVal = mockSlot
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		attData.BeaconBlockRoot: {},
	}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		mockEpoch * mockSlotsPerEpoch:                 {Root: attData.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(aggregation.ErrIsSuperset).Times(1)
	events := make(chan *beaconevents.EventStream, 4)
	sub := t.emitters.Operation().Subscribe(events)
	defer sub.Unsubscribe()

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: true,
	})
	t.Require().NoError(err)

	select {
	case event := <-events:
		t.Equal(beaconevents.OpAttestation, event.Event)
	default:
		t.Fail("no attestation event emitted")
	}
}

func (t *attestationTestSuite) TestAttestationGossipNotAcceptedBeforeSignatureVerification() {
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
		return [32]byte{}, nil
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return false, nil
	})
	t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).AnyTimes()
	t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).AnyTimes()
	t.mockForkChoice.HighestSeenVal = mockSlot

	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		attData.BeaconBlockRoot: {},
	}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		mockEpoch * mockSlotsPerEpoch:                 {Root: attData.Target.Root},
		finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Times(0)

	t.attService.(*attestationService).batchSignatureVerifier.Start()
	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      att,
		ImmediateProcess: false,
	})
	t.Require().ErrorIs(err, ErrInvalidBlsSignature)
}

func (t *attestationTestSuite) TestAttestationGossipPreForkAttestationOnPostForkTopicNotAccepted() {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0

	_, st, _ := tests.GetBellatrixRandom()
	slot := st.Slot()
	epoch := slot / cfg.SlotsPerEpoch
	cfg.GloasForkEpoch = epoch + 1
	committee, err := st.GetBeaconCommitee(slot, 0)
	t.Require().NoError(err)
	t.Require().NotEmpty(committee)

	blockRoot, err := st.BlockRoot()
	t.Require().NoError(err)
	targetRoot := common.Hash{1, 2, 3}
	finalizedCheckpoint := solid.Checkpoint{Epoch: 1, Root: common.Hash{4, 5, 6}}
	singleAttestation := &solid.SingleAttestation{
		CommitteeIndex: 0,
		AttesterIndex:  uint64(committee[0]),
		Data: &solid.AttestationData{
			Slot:            slot,
			BeaconBlockRoot: blockRoot,
			Source:          st.CurrentJustifiedCheckpoint(),
			Target:          solid.Checkpoint{Epoch: epoch, Root: targetRoot},
		},
		Signature: common.Bytes96{1},
	}
	encoded, err := singleAttestation.EncodeSSZ(nil)
	t.Require().NoError(err)

	t.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	t.Require().NoError(t.syncedData.OnHeadState(st))
	t.beaconConfig = &cfg
	batchSignatureVerifier := NewBatchSignatureVerifier(t.T().Context(), nil)
	batchSignatureVerifier.Start()
	t.attService = NewAttestationService(
		context.Background(),
		t.mockForkChoice,
		t.aggregationPool,
		t.ethClock,
		t.syncedData,
		&cfg,
		&clparams.NetworkConfig{},
		beaconevents.NewEventEmitter(),
		batchSignatureVerifier,
		false,
	)

	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return st.CommitteeCount(epoch)
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	computeSigningRoot = func(obj ssz.HashableSSZ, domain []byte) ([32]byte, error) {
		return [32]byte{}, nil
	}
	blsVerifyMultipleSignatures = withoutDecompressed(func(signatures, signRoots, pks [][]byte) (bool, error) {
		return true, nil
	})
	t.ethClock.EXPECT().GetEpochAtSlot(slot).Return(epoch).AnyTimes()
	t.ethClock.EXPECT().GetCurrentSlot().Return(slot).AnyTimes()
	topicClock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	messageDigest, err := topicClock.ComputeForkDigest(epoch)
	t.Require().NoError(err)
	postForkDigest, err := topicClock.ComputeForkDigest(epoch + 1)
	t.Require().NoError(err)
	t.ethClock.EXPECT().ComputeForkDigest(epoch).Return(messageDigest, nil).Times(2)
	t.mockForkChoice.HighestSeenVal = slot
	t.mockForkChoice.Headers = map[common.Hash]*cltypes.BeaconBlockHeader{
		blockRoot: {},
	}
	t.mockForkChoice.Ancestors = map[uint64]forkchoice.ForkChoiceNode{
		epoch * cfg.SlotsPerEpoch:                     {Root: targetRoot},
		finalizedCheckpoint.Epoch * cfg.SlotsPerEpoch: {Root: finalizedCheckpoint.Root},
	}
	t.mockForkChoice.FinalizedCheckpointVal = finalizedCheckpoint
	t.aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	gloasMessage, err := t.attService.DecodeGossipMessage("peer", encoded, clparams.GloasVersion)
	t.Require().NoError(err)
	gloasMessage.SetTopicForkDigest(postForkDigest)
	err = t.attService.ProcessMessage(context.Background(), common.NewUint64(1), gloasMessage)
	t.Require().ErrorIs(err, ErrIgnore)

	fuluMessage, err := t.attService.DecodeGossipMessage("peer", encoded, clparams.FuluVersion)
	t.Require().NoError(err)
	fuluMessage.SetTopicForkDigest(messageDigest)
	t.Require().NoError(t.attService.ProcessMessage(context.Background(), common.NewUint64(1), fuluMessage))
}

func TestAttestationGossipRejectsDifferentBPOForkDigest(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = cfg.FarFutureEpoch
	cfg.BlobSchedule = []clparams.BlobParameters{
		{Epoch: 1, MaxBlobsPerBlock: 15},
		{Epoch: 2, MaxBlobsPerBlock: 21},
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	oldDigest, err := clock.ComputeForkDigest(1)
	require.NoError(t, err)
	messageDigest, err := clock.ComputeForkDigest(2)
	require.NoError(t, err)
	require.Equal(t, clparams.FuluVersion, cfg.GetCurrentStateVersion(1))
	require.Equal(t, clparams.FuluVersion, cfg.GetCurrentStateVersion(2))
	require.NotEqual(t, oldDigest, messageDigest)

	message := &AttestationForGossip{
		SingleAttestation: &solid.SingleAttestation{Data: &solid.AttestationData{Slot: 2 * cfg.SlotsPerEpoch}},
		Receiver:          &sentinelproto.Peer{Pid: "peer"},
	}
	message.SetTopicForkDigest(oldDigest)
	service := &attestationService{ethClock: clock, beaconCfg: &cfg}

	err = service.ProcessMessage(context.Background(), nil, message)
	require.ErrorIs(t, err, ErrIgnore)
	require.Contains(t, err.Error(), "fork digest does not match topic")
}

func (t *attestationTestSuite) TestAttestationProcessMessageRejectsBeyondNextEpochDespiteForkchoiceHavingSeenIt() {
	beyondNextEpochSlot := mockSlot + 2*mockSlotsPerEpoch
	beyondNextEpoch := mockEpoch + 2
	beyondNextEpochAttData := *attData
	beyondNextEpochAttData.Slot = beyondNextEpochSlot
	beyondNextEpochAttData.Source.Epoch = beyondNextEpoch - 1
	beyondNextEpochAttData.Target.Epoch = beyondNextEpoch
	beyondNextEpochAtt := *att
	beyondNextEpochAtt.Data = &beyondNextEpochAttData

	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
		return 8
	}
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
		return 1
	}
	t.ethClock.EXPECT().GetEpochAtSlot(beyondNextEpochSlot).Return(beyondNextEpoch).Times(1)
	t.ethClock.EXPECT().GetCurrentSlot().Return(beyondNextEpochSlot).Times(1)
	t.mockForkChoice.HighestSeenVal = beyondNextEpochSlot

	err := t.attService.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{
		Attestation:      &beyondNextEpochAtt,
		ImmediateProcess: true,
	})

	t.Require().Error(err)
	t.Require().Contains(err.Error(), "too far from attestation epoch")
}

func (t *attestationTestSuite) TestGloasAttestationIndexValidation() {
	// Override beacon config to enable Gloas version
	gloasConfig := &clparams.BeaconChainConfig{
		SlotsPerEpoch:      mockSlotsPerEpoch,
		AltairForkEpoch:    0,
		BellatrixForkEpoch: 0,
		CapellaForkEpoch:   0,
		DenebForkEpoch:     0,
		ElectraForkEpoch:   0,
		FuluForkEpoch:      0,
		GloasForkEpoch:     0,
	}

	type args struct {
		ctx    context.Context
		subnet *uint64
		msg    *solid.SingleAttestation
	}
	tests := []struct {
		name    string
		wantErr bool
		errMsg  string
		mock    func()
		args    args
	}{
		{
			name: "Gloas: reject attestation data index >= 2",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).MaxTimes(1)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg: &solid.SingleAttestation{
					CommitteeIndex: 0,
					AttesterIndex:  0,
					Data: &solid.AttestationData{
						Slot:            mockSlot,
						CommitteeIndex:  2, // index >= 2 should be rejected
						BeaconBlockRoot: [32]byte{0, 4, 2, 6},
						Source:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
						Target:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
					},
					Signature: [96]byte{'a', 'b', 'c', 'd', 'e', 'f'},
				},
			},
			wantErr: true,
			errMsg:  "attestation data index must be less than 2",
		},
		{
			name: "Gloas: accept attestation data index 0",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg: &solid.SingleAttestation{
					CommitteeIndex: 0,
					AttesterIndex:  0,
					Data: &solid.AttestationData{
						Slot:            mockSlot,
						CommitteeIndex:  0, // index 0 should pass this check
						BeaconBlockRoot: [32]byte{0, 4, 2, 6},
						Source:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
						Target:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
					},
					Signature: [96]byte{'a', 'b', 'c', 'd', 'e', 'f'},
				},
			},
			// Will fail later (attester not in committee or block not found), but NOT due to index check
			wantErr: true,
			errMsg:  "", // any error other than "attestation data index must be less than 2"
		},
		{
			name: "Gloas: accept attestation data index 1",
			mock: func() {
				computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 {
					return 8
				}
				computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 {
					return 1
				}
				t.ethClock.EXPECT().GetEpochAtSlot(mockSlot).Return(mockEpoch).Times(1)
				t.ethClock.EXPECT().GetCurrentSlot().Return(mockSlot).Times(1)
			},
			args: args{
				ctx:    context.Background(),
				subnet: common.NewUint64(1),
				msg: &solid.SingleAttestation{
					CommitteeIndex: 0,
					AttesterIndex:  0,
					Data: &solid.AttestationData{
						Slot:            mockSlot,
						CommitteeIndex:  1, // index 1 should pass this check
						BeaconBlockRoot: [32]byte{0, 4, 2, 6},
						Source:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
						Target:          solid.Checkpoint{Epoch: mockEpoch, Root: [32]byte{1, 0}},
					},
					Signature: [96]byte{'a', 'b', 'c', 'd', 'e', 'f'},
				},
			},
			// Will fail later (attester not in committee or block not found), but NOT due to index check
			wantErr: true,
			errMsg:  "", // any error other than "attestation data index must be less than 2"
		},
	}

	for _, tt := range tests {
		log.Printf("test case: %s", tt.name)
		t.setupWithConfig(gloasConfig)

		tt.mock()
		err := t.attService.ProcessMessage(tt.args.ctx, tt.args.subnet, &AttestationForGossip{
			SingleAttestation: tt.args.msg,
			ImmediateProcess:  true,
		})
		if tt.wantErr {
			t.Require().Error(err, "test case: %s", tt.name)
			if tt.errMsg != "" {
				t.Require().Contains(err.Error(), tt.errMsg, "test case: %s", tt.name)
				t.Require().NotErrorIs(err, ErrIgnore, "test case: %s", tt.name)
			} else {
				// Should NOT be the index check error
				t.Require().NotContains(err.Error(), "attestation data index must be less than 2", "test case: %s", tt.name)
			}
		} else {
			t.Require().NoError(err, "test case: %s", tt.name)
		}
		t.True(t.gomockCtrl.Satisfied())
	}
}

func TestAttestation(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	suite.Run(t, &attestationTestSuite{})
}

func newLateBlockAttestationService(t *testing.T, ctx context.Context, aggregationPool aggregation.AggregationPool, sentinel sentinelproto.SentinelClient) (AttestationService, *lateBlockForkChoice) {
	t.Helper()
	beaconCfg := &clparams.BeaconChainConfig{SlotsPerEpoch: mockSlotsPerEpoch, SecondsPerSlot: 12, MaxCommitteesPerSlot: 64, ElectraForkEpoch: 100000}
	return newLateBlockAttestationServiceWithConfig(t, ctx, beaconCfg, aggregationPool, sentinel)
}

func newLateBlockAttestationServiceWithConfig(t *testing.T, ctx context.Context, beaconCfg *clparams.BeaconChainConfig, aggregationPool aggregation.AggregationPool, sentinel sentinelproto.SentinelClient) (AttestationService, *lateBlockForkChoice) {
	t.Helper()
	saveSignatureGlobals(t)
	saveCommitteeGlobals(t)
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 { return 8 }
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 { return 1 }
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }

	clock := clockAtSlot(&clparams.MainnetBeaconConfig, mockSlot, 0)

	_, st, _ := tests.GetBellatrixRandom()
	syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, syncedData.OnHeadState(st))
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	forkChoice := &lateBlockForkChoice{
		ForkChoiceStorageMock: &mock_services.ForkChoiceStorageMock{
			Headers: map[common.Hash]*cltypes.BeaconBlockHeader{attData.BeaconBlockRoot: {}},
			Ancestors: map[uint64]forkchoice.ForkChoiceNode{
				mockEpoch * mockSlotsPerEpoch:                 {Root: attData.Target.Root},
				finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
			},
			FinalizedCheckpointVal: finalizedCheckpoint,
			HighestSeenVal:         mockSlot,
		},
		root: attData.BeaconBlockRoot,
	}

	verifier := NewBatchSignatureVerifier(t.Context(), sentinel)
	verifier.Start()
	service := NewAttestationService(ctx, forkChoice, aggregationPool, clock, syncedData, beaconCfg, &clparams.NetworkConfig{}, beaconevents.NewEventEmitter(), verifier, false)
	return service, forkChoice
}

func TestAttestationForLateBlockIsProcessedOnceBlockArrives(t *testing.T) {
	processed := make(chan struct{})
	aggregationPool := mockAggregation.NewMockAggregationPool(gomock.NewController(t))
	aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).DoAndReturn(func(*solid.Attestation, *bls.Signature) error {
		close(processed)
		return nil
	}).Times(1)
	service, forkChoice := newLateBlockAttestationService(t, t.Context(), aggregationPool, nil)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })

	err := service.ProcessMessage(t.Context(), common.NewUint64(1), &AttestationForGossip{Attestation: att})
	require.ErrorIs(t, err, ErrIgnore)

	forkChoice.arrived.Store(true)
	select {
	case <-processed:
	case <-time.After(5 * time.Second):
		t.Fatal("attestation was not processed after its block arrived")
	}
}

type recordingBanSentinel struct {
	sentinelproto.SentinelClient
	banned chan string
}

func (s *recordingBanSentinel) BanPeer(_ context.Context, p *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.banned <- p.Pid
	return &sentinelproto.EmptyMessage{}, nil
}

func TestAttestationForLateBlockWithInvalidSignatureBansSender(t *testing.T) {
	sentinel := &recordingBanSentinel{banned: make(chan string, 1)}
	service, forkChoice := newLateBlockAttestationService(t, t.Context(), noVerifiedAttestations(t), sentinel)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return false, nil })

	err := service.ProcessMessage(t.Context(), common.NewUint64(1), &AttestationForGossip{
		Attestation: att,
		Receiver:    &sentinelproto.Peer{Pid: "sender"},
	})
	require.ErrorIs(t, err, ErrIgnore)

	forkChoice.arrived.Store(true)
	select {
	case pid := <-sentinel.banned:
		require.Equal(t, "sender", pid)
	case <-time.After(5 * time.Second):
		t.Fatal("sender of the replayed attestation was not banned")
	}
}

func TestReplayedAttestationBansSenderOnlyWhenRejected(t *testing.T) {
	tests := []struct {
		name         string
		subnet       uint64
		beforeReplay func(*attestationService, *lateBlockForkChoice)
		wantBan      bool
	}{
		{
			name:    "wrong subnet",
			subnet:  2,
			wantBan: true,
		},
		{
			name:   "target block is not an ancestor",
			subnet: 1,
			beforeReplay: func(_ *attestationService, forkChoice *lateBlockForkChoice) {
				forkChoice.Ancestors[mockEpoch*mockSlotsPerEpoch] = forkchoice.ForkChoiceNode{Root: common.Hash{9}}
			},
			wantBan: true,
		},
		{
			name:   "finalized checkpoint is not an ancestor",
			subnet: 1,
			beforeReplay: func(_ *attestationService, forkChoice *lateBlockForkChoice) {
				forkChoice.FinalizedCheckpointVal = solid.Checkpoint{Root: common.Hash{9}, Epoch: forkChoice.FinalizedCheckpointVal.Epoch}
			},
		},
		{
			name:   "not synced",
			subnet: 1,
			beforeReplay: func(s *attestationService, _ *lateBlockForkChoice) {
				s.syncedDataManager.UnsetHeadState()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sentinel := &recordingBanSentinel{banned: make(chan string, 2)}
			service, forkChoice := newLateBlockAttestationService(t, cancelledContext(t), noVerifiedAttestations(t), sentinel)
			msg := &AttestationForGossip{Attestation: att, Receiver: &sentinelproto.Peer{Pid: "sender"}}

			banned := replayLateAttestation(t, service.(*attestationService), forkChoice, sentinel, tt.subnet, msg, tt.beforeReplay)
			if tt.wantBan {
				require.Equal(t, []string{"sender"}, banned)
			} else {
				require.Empty(t, banned)
			}
		})
	}
}

// Gossip always decodes a SingleAttestation, so every replay in production runs the Electra-or-later path.
func TestReplayedElectraAttestationBansSenderOnlyWhenRejected(t *testing.T) {
	tests := []struct {
		name        string
		member      bool
		alreadySeen bool
		wantBan     bool
	}{
		{
			name:    "attester is not in the committee",
			wantBan: true,
		},
		{
			// Since Electra the seen check comes first, so this is IGNORE and not the REJECT for a non-member.
			name:        "already seen and attester is not in the committee",
			alreadySeen: true,
		},
		{
			name:        "already seen committee member",
			member:      true,
			alreadySeen: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sentinel := &recordingBanSentinel{banned: make(chan string, 2)}
			// Electra runs at the test epoch, with the later forks after it.
			beaconCfg := &clparams.BeaconChainConfig{
				SlotsPerEpoch:        mockSlotsPerEpoch,
				SecondsPerSlot:       12,
				MaxCommitteesPerSlot: 64,
				ElectraForkEpoch:     mockEpoch,
				FuluForkEpoch:        mockEpoch + 1,
				GloasForkEpoch:       mockEpoch + 2,
			}
			service, forkChoice := newLateBlockAttestationServiceWithConfig(t, cancelledContext(t), beaconCfg, noVerifiedAttestations(t), sentinel)
			attService := service.(*attestationService)

			var (
				committee      []uint32
				validatorCount int
			)
			require.NoError(t, attService.syncedDataManager.ViewHeadState(func(headState *state.CachingBeaconState) error {
				var err error
				committee, err = headState.GetBeaconCommitee(mockSlot, 0)
				validatorCount = headState.ValidatorLength()
				return err
			}))
			require.NotEmpty(t, committee)
			attester := validatorOutsideCommittee(t, validatorCount, committee)
			if tt.member {
				attester = uint64(committee[0])
			}
			data := *attData
			data.CommitteeIndex = 0
			msg := &AttestationForGossip{
				SingleAttestation: &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: &data},
				Receiver:          &sentinelproto.Peer{Pid: "sender"},
			}

			banned := replayLateAttestation(t, attService, forkChoice, sentinel, 1, msg, func(s *attestationService, _ *lateBlockForkChoice) {
				if tt.alreadySeen {
					// Once a vote for this validator and target epoch is claimed, every later message for the pair is IGNORE.
					require.True(t, s.validatorVotes.claim(attester, mockEpoch))
				}
			})
			if tt.wantBan {
				require.Equal(t, []string{"sender"}, banned)
			} else {
				require.Empty(t, banned)
			}
		})
	}
}

// A cancelled service context stops the replay loop, so the test runs the replays itself.
func cancelledContext(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func noVerifiedAttestations(t *testing.T) aggregation.AggregationPool {
	aggregationPool := mockAggregation.NewMockAggregationPool(gomock.NewController(t))
	aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Times(0)
	return aggregationPool
}

// replayLateAttestation queues msg for a block that has not arrived, runs beforeReplay, replays msg once the
// block arrives and returns the peers that the replay banned.
func replayLateAttestation(
	t *testing.T,
	service *attestationService,
	forkChoice *lateBlockForkChoice,
	sentinel *recordingBanSentinel,
	subnet uint64,
	msg *AttestationForGossip,
	beforeReplay func(*attestationService, *lateBlockForkChoice),
) []string {
	t.Helper()
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })

	err := service.ProcessMessage(t.Context(), common.NewUint64(subnet), msg)
	require.ErrorIs(t, err, ErrBlockNotSeen)

	if beforeReplay != nil {
		beforeReplay(service, forkChoice)
	}
	forkChoice.arrived.Store(true)
	service.awaitingBlock.replayArrived(t.Context(), time.Now())
	service.batchSignatureVerifier.banPeer(&sentinelproto.Peer{Pid: "marker"})

	var banned []string
	for {
		select {
		case pid := <-sentinel.banned:
			if pid == "marker" {
				return banned
			}
			banned = append(banned, pid)
		case <-time.After(5 * time.Second):
			t.Fatal("peer bans were not processed")
		}
	}
}

// The pool gets the signature the batch verifier decompressed, not nil and not a decompression of the attestation's bytes.
func TestAttestationHandsThePoolTheSignatureTheBatchVerifierDecompressed(t *testing.T) {
	saveSignatureGlobals(t)
	saveCommitteeGlobals(t)
	computeCommitteeCountPerSlot = func(_ abstract.BeaconStateReader, _, _ uint64) uint64 { return 8 }
	computeSubnetForAttestation = func(_, _, _, _, _ uint64) uint64 { return 1 }
	computeSigningRoot = func(ssz.HashableSSZ, []byte) ([32]byte, error) { return [32]byte{}, nil }
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	decompressed, err := bls.NewSignatureFromBytes(key.Sign([]byte("decompressed by the verifier")).Bytes())
	require.NoError(t, err)
	blsVerifyMultipleSignatures = func(sigs, _, _ [][]byte, _ []bls.PublicKey) (bool, []bls.Signature, error) {
		verified := make([]bls.Signature, len(sigs))
		for i := range verified {
			verified[i] = *decompressed
		}
		return true, verified, nil
	}

	ctrl := gomock.NewController(t)
	clock := clockAtSlot(&clparams.MainnetBeaconConfig, mockSlot, 0)
	received := make(chan *bls.Signature, 1)
	aggregationPool := mockAggregation.NewMockAggregationPool(ctrl)
	aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).DoAndReturn(func(_ *solid.Attestation, sig *bls.Signature) error {
		received <- sig
		return nil
	}).Times(1)

	_, st, _ := tests.GetBellatrixRandom()
	syncedData := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, syncedData.OnHeadState(st))
	finalizedCheckpoint := solid.Checkpoint{Root: [32]byte{1, 0}, Epoch: 1}
	forkChoice := &lateBlockForkChoice{
		ForkChoiceStorageMock: &mock_services.ForkChoiceStorageMock{
			Headers: map[common.Hash]*cltypes.BeaconBlockHeader{attData.BeaconBlockRoot: {}},
			Ancestors: map[uint64]forkchoice.ForkChoiceNode{
				mockEpoch * mockSlotsPerEpoch:                 {Root: attData.Target.Root},
				finalizedCheckpoint.Epoch * mockSlotsPerEpoch: {Root: finalizedCheckpoint.Root},
			},
			FinalizedCheckpointVal: finalizedCheckpoint,
			HighestSeenVal:         mockSlot,
		},
		root: attData.BeaconBlockRoot,
	}
	forkChoice.arrived.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	verifier := NewBatchSignatureVerifier(ctx, nil)
	verifier.Start()
	beaconCfg := &clparams.BeaconChainConfig{SlotsPerEpoch: mockSlotsPerEpoch, SecondsPerSlot: 12, MaxCommitteesPerSlot: 64, ElectraForkEpoch: 100000}
	service := NewAttestationService(ctx, forkChoice, aggregationPool, clock, syncedData, beaconCfg, &clparams.NetworkConfig{}, beaconevents.NewEventEmitter(), verifier, false)

	require.NoError(t, service.ProcessMessage(context.Background(), common.NewUint64(1), &AttestationForGossip{Attestation: att}))
	select {
	case sig := <-received:
		require.NotNil(t, sig)
		require.True(t, bytes.Equal(decompressed.Bytes(), sig.Bytes()))
	case <-time.After(5 * time.Second):
		t.Fatal("attestation was not added to the pool")
	}
}

// TestAttestationGossipSlotWindow checks that ProcessMessage applies inGossipSlotWindow on both the Attestation and
// the SingleAttestation path. TestInGossipSlotWindow covers the window itself.
func (t *attestationTestSuite) TestAttestationGossipSlotWindow() {
	farFuture := clparams.MainnetBeaconConfig.FarFutureEpoch
	for _, tc := range []struct {
		name      string
		electra   bool
		slot      uint64
		nowSlot   uint64
		nowOffset time.Duration
		inWindow  bool
	}{
		{name: "deneb previous epoch beyond range", slot: 288, nowSlot: 351, inWindow: true},
		{name: "electra previous epoch beyond range", electra: true, slot: 288, nowSlot: 351, inWindow: true},
		{name: "electra two epochs old past disparity", electra: true, slot: 319, nowSlot: 352, nowOffset: 501 * time.Millisecond},
	} {
		t.Run(tc.name, func() {
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch = 0
			cfg.BellatrixForkEpoch = 0
			cfg.CapellaForkEpoch = 0
			cfg.DenebForkEpoch = 0
			cfg.ElectraForkEpoch = farFuture
			if tc.electra {
				cfg.ElectraForkEpoch = 0
			}
			cfg.FuluForkEpoch = farFuture
			cfg.GloasForkEpoch = farFuture
			clock := clockAtSlot(&cfg, tc.nowSlot, tc.nowOffset)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			verifier := NewBatchSignatureVerifier(ctx, nil)
			service := NewAttestationService(ctx, t.mockForkChoice, t.aggregationPool, clock, t.syncedData, &cfg, aggregateTestNetworkConfig, t.emitters, verifier, false)

			data := *attData
			data.Slot = tc.slot
			data.Target.Epoch = tc.slot / cfg.SlotsPerEpoch
			msg := &AttestationForGossip{ImmediateProcess: true}
			if tc.electra {
				data.CommitteeIndex = 0
				msg.SingleAttestation = &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: 1, Data: &data}
			} else {
				attestation := *att
				attestation.Data = &data
				msg.Attestation = &attestation
			}

			err := service.ProcessMessage(ctx, common.NewUint64(1), msg)

			// In the window the next check is the head-state epoch range: the head state is far behind these slots.
			t.Require().ErrorIs(err, ErrIgnore)
			if tc.inWindow {
				t.Require().ErrorContains(err, "too far from attestation epoch")
				return
			}
			t.Require().ErrorContains(err, "not in propagation range")
		})
	}
}

func TestFastConfirmationAttestationFlushWithLaggingSubscriber(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func(_, _, _ [][]byte) (bool, error) { return true, nil })
	verifier := NewBatchSignatureVerifier(t.Context(), nil)
	aggregationPool := mockAggregation.NewMockAggregationPool(gomock.NewController(t))
	aggregationPool.EXPECT().AddVerifiedAttestation(att, gomock.Any()).Return(nil)
	service := &attestationService{
		enableFastConfirmation: true,
		aggregationPool:        aggregationPool,
		emitters:               beaconevents.NewEventEmitter(),
	}
	lagging := service.emitters.Operation().Subscribe(make(chan *beaconevents.EventStream))
	defer lagging.Unsubscribe()
	events := make(chan *beaconevents.EventStream, 1)
	subscriber := service.emitters.Operation().Subscribe(events)
	defer subscriber.Unsubscribe()
	entry := newRepeatedSignatureEntry(1, 1)
	entry.F = func() {
		service.onVerifiedAttestation(att, &AttestationForGossip{Attestation: att}, nil)
	}
	verifier.attVerifyAndExecute <- entry
	verifier.Start()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	require.NoError(t, verifier.FlushAttestations(ctx))
	require.Len(t, events, 1)
	select {
	case err := <-lagging.Err():
		require.ErrorIs(t, err, event.ErrSubscriberLagged)
	default:
		t.Fatal("the lagging subscriber was not notified")
	}
}
