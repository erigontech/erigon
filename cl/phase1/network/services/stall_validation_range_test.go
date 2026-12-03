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
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/aggregation/mock_services"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

type stallValidationFixture struct {
	config      clparams.BeaconChainConfig
	store       *forkchoice.ForkChoiceStore
	synced      *synced_data.SyncedDataManager
	clock       *eth_clock.MockEthereumClock
	anchor      *state.CachingBeaconState
	anchorRoot  common.Hash
	attestation *solid.SingleAttestation
	committee   []uint32
}

func TestValidationEpochRangeStallGates(t *testing.T) {
	_, head, _ := tests.GetElectraRandom()
	headEpoch := state.Epoch(head)
	slotsPerEpoch := head.BeaconConfig().SlotsPerEpoch
	horizon := forkchoice.StallHorizonEpoch(headEpoch)
	cases := []struct {
		name        string
		highestSeen uint64
		currentSlot uint64
		stall       bool
		wantCurrent uint64
	}{
		{
			name:        "no stall signal",
			highestSeen: head.Slot(),
			currentSlot: (headEpoch + 3) * slotsPerEpoch,
			wantCurrent: headEpoch + 2,
		},
		{
			name:        "newer block seen",
			highestSeen: head.Slot() + 1,
			currentSlot: (headEpoch + 3) * slotsPerEpoch,
			stall:       true,
			wantCurrent: headEpoch + 1,
		},
		{
			name:        "stall signal below horizon",
			highestSeen: head.Slot(),
			currentSlot: (headEpoch + 3) * slotsPerEpoch,
			stall:       true,
			wantCurrent: headEpoch + 3,
		},
		{
			name:        "past horizon",
			highestSeen: head.Slot(),
			currentSlot: (horizon + 1) * slotsPerEpoch,
			stall:       true,
			wantCurrent: horizon,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, current := validationEpochRange(head, test.highestSeen, test.currentSlot, test.stall)
			require.Equal(t, test.wantCurrent, current)
		})
	}
}

func newStallValidationFixture(t *testing.T, version clparams.StateVersion) *stallValidationFixture {
	t.Helper()
	_, anchor, _ := tests.GetElectraRandom()
	anchor.SetVersion(version)
	header := anchor.LatestBlockHeader()
	header.Slot = anchor.Slot()
	anchor.SetLatestBlockHeader(&header)
	config := *anchor.BeaconConfig()
	config.AltairForkEpoch = 0
	config.BellatrixForkEpoch = 0
	config.CapellaForkEpoch = 0
	config.DenebForkEpoch = 0
	config.ElectraForkEpoch = 0
	config.FuluForkEpoch = config.FarFutureEpoch
	config.GloasForkEpoch = config.FarFutureEpoch
	if version == clparams.FuluVersion {
		config.FuluForkEpoch = 0
	}
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	synced := synced_data.NewSyncedDataManager(&config, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(
		nil,
		anchor,
		nil,
		pool.NewOperationsPool(&config),
		graph,
		beaconevents.NewEventEmitter(),
		synced,
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, root))

	targetSlot := (state.Epoch(anchor) + 3) * config.SlotsPerEpoch
	advanced, err := anchor.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, targetSlot))
	committee, err := advanced.GetBeaconCommitee(targetSlot, 0)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	store.MarkStallObserved(targetSlot, store.HighestSeen())

	return &stallValidationFixture{
		config:     config,
		store:      store,
		synced:     synced,
		clock:      eth_clock.NewMockEthereumClock(gomock.NewController(t)),
		anchor:     anchor,
		anchorRoot: root,
		attestation: &solid.SingleAttestation{
			CommitteeIndex: 0,
			AttesterIndex:  uint64(committee[0]),
			Data: &solid.AttestationData{
				Slot:            targetSlot,
				CommitteeIndex:  0,
				BeaconBlockRoot: root,
				Source:          store.FinalizedCheckpoint(),
				Target:          solid.Checkpoint{Epoch: state.Epoch(anchor) + 3, Root: root},
			},
			Signature: common.Bytes96{1},
		},
		committee: committee,
	}
}

func TestStallValidationAcceptsWire(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		return true, nil
	})
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			t.Run("attestation", func(t *testing.T) {
				testStallValidationAcceptsAttestationFromWire(t, version)
			})
			t.Run("aggregate", func(t *testing.T) {
				testStallValidationAcceptsAggregateFromWire(t, version)
			})
		})
	}
}

func testStallValidationAcceptsAttestationFromWire(t *testing.T, version clparams.StateVersion) {
	fixture := newStallValidationFixture(t, version)
	networkConfig, _ := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	ctrl := gomock.NewController(t)
	aggregationPool := mock_services.NewMockAggregationPool(ctrl)
	var accepted *solid.Attestation
	aggregationPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).DoAndReturn(func(att *solid.Attestation, _ *bls.Signature) error {
		accepted = att
		return nil
	}).Times(1)
	service := NewAttestationService(
		t.Context(),
		fixture.store,
		aggregationPool,
		fixture.clock,
		fixture.synced,
		&fixture.config,
		networkConfig,
		beaconevents.NewEventEmitter(),
		NewBatchSignatureVerifier(t.Context(), nil),
	)
	fixture.clock.EXPECT().GetEpochAtSlot(fixture.attestation.Data.Slot).Return(fixture.attestation.Data.Target.Epoch).Times(1)
	fixture.clock.EXPECT().GetCurrentSlot().Return(fixture.attestation.Data.Slot).Times(1)
	encoded, err := fixture.attestation.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded, err := service.DecodeGossipMessage("peer", encoded, version)
	require.NoError(t, err)
	decoded.ImmediateProcess = true
	subnet := uint64(0)
	require.NoError(t, service.ProcessMessage(t.Context(), &subnet, decoded))
	require.NotNil(t, accepted)
	require.True(t, accepted.AggregationBits.GetBitAt(0))
}

func testStallValidationAcceptsAggregateFromWire(t *testing.T, version clparams.StateVersion) {
	fixture := newStallValidationFixture(t, version)
	att := fixture.attestation
	aggregate, err := att.ToAttestation(0, len(fixture.committee), int(fixture.config.MaxCommitteesPerSlot), &fixture.config)
	require.NoError(t, err)
	signed := &cltypes.SignedAggregateAndProof{
		Message: &cltypes.AggregateAndProof{
			AggregatorIndex: uint64(fixture.committee[0]),
			Aggregate:       aggregate,
			SelectionProof:  common.Bytes96{1},
		},
		Signature: common.Bytes96{1},
	}
	signed.SetVersion(version)
	encoded, err := signed.EncodeSSZ(nil)
	require.NoError(t, err)
	decodedService := NewAggregateAndProofService(
		t.Context(),
		fixture.synced,
		fixture.store,
		fixture.clock,
		&fixture.config,
		pool.NewOperationsPool(&fixture.config),
		true,
		NewBatchSignatureVerifier(t.Context(), nil),
	)
	decoded, err := decodedService.DecodeGossipMessage("peer", encoded, version)
	require.NoError(t, err)
	decoded.ImmediateProcess = true
	fixture.clock.EXPECT().GetCurrentSlot().Return(att.Data.Slot).Times(1)
	require.NoError(t, decodedService.ProcessMessage(t.Context(), nil, decoded))
}

func TestStallHorizonColdCommittee(t *testing.T) {
	_, anchor, _ := tests.GetElectraRandom()
	cfg := anchor.BeaconConfig()
	width := cfg.SlotsPerEpoch
	for _, offset := range []uint64{0, width / 2, width - 1} {
		t.Run(fmt.Sprintf("head_offset_%d", offset), func(t *testing.T) {
			head, err := anchor.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(head, (state.Epoch(anchor)+1)*width+offset))
			header := head.LatestBlockHeader()
			header.Slot = head.Slot()
			head.SetLatestBlockHeader(&header)
			synced := synced_data.NewSyncedDataManager(cfg, true)
			graph, err := fork_graph.NewForkGraphDisk(head, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			target := solid.Checkpoint{Epoch: state.Epoch(head) + 4, Root: graph.AnchorRoot()}
			store, err := forkchoice.NewForkChoiceStore(nil, head, nil, pool.NewOperationsPool(cfg), graph,
				beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(),
				validator_params.NewValidatorParams(), false, nil)
			require.NoError(t, err)
			slot := target.Epoch*width + width - 1
			store.MarkStallObserved(slot, store.HighestSeen())
			_, upper := validationEpochRange(head, store.HighestSeen(), slot, store.StallObserved(slot))
			require.Equal(t, target.Epoch, upper)
			_, _, err = store.TargetBeaconCommittee(target, slot, 0, nil)
			require.NoError(t, err)
		})
	}
}

type stallAttestationSetup struct {
	advanced *state.CachingBeaconState
	netCfg   *clparams.NetworkConfig
	subnet   uint64
	att      *solid.SingleAttestation
}

func newStallAttestationSetup(t *testing.T, f *stallValidationFixture, slot uint64, target solid.Checkpoint) *stallAttestationSetup {
	t.Helper()
	width := f.config.SlotsPerEpoch
	advanced, err := f.anchor.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, target.Epoch*width))
	committee, err := advanced.GetBeaconCommitee(slot, 0)
	require.NoError(t, err)
	require.NotEmpty(t, committee)
	netCfg := &clparams.NetworkConfig{AttestationSubnetCount: 64, AttestationPropagationSlotRange: width}
	count := computeCommitteeCountPerSlot(advanced, slot, width)
	subnet := computeSubnetForAttestation(count, slot, 0, width, netCfg.AttestationSubnetCount)
	att := &solid.SingleAttestation{
		AttesterIndex: uint64(committee[0]),
		Data: &solid.AttestationData{
			Slot: slot, Target: target, BeaconBlockRoot: f.anchorRoot, Source: f.store.FinalizedCheckpoint(),
		},
	}
	return &stallAttestationSetup{advanced: advanced, netCfg: netCfg, subnet: subnet, att: att}
}

func TestStallHorizonCacheAgreement(t *testing.T) {
	f := newStallValidationFixture(t, clparams.ElectraVersion)
	width := f.config.SlotsPerEpoch
	target := solid.Checkpoint{Epoch: state.Epoch(f.anchor) + 4, Root: f.anchorRoot}
	slot := f.anchor.Slot() + 4*width + 1
	require.Equal(t, target.Epoch, slot/width)
	f.store.MarkStallObserved(slot, f.store.HighestSeen())
	s := newStallAttestationSetup(t, f, slot, target)
	domain, err := fork.ComputeDomainAtEpoch(&f.config, f.config.DomainBeaconAttester, target.Epoch, s.advanced.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(s.att.Data, domain)
	require.NoError(t, err)
	var scalar [32]byte
	binary.BigEndian.PutUint64(scalar[24:], s.att.AttesterIndex+1)
	key, err := bls.NewPrivateKeyFromBytes(scalar[:])
	require.NoError(t, err)
	copy(s.att.Signature[:], key.Sign(root[:]).Bytes())
	wire, err := s.att.EncodeSSZ(nil)
	require.NoError(t, err)

	attPool := mock_services.NewMockAggregationPool(gomock.NewController(t))
	attPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	f.clock.EXPECT().GetEpochAtSlot(slot).Return(target.Epoch).Times(2)
	f.clock.EXPECT().GetCurrentSlot().Return(slot).Times(2)
	process := func() error {
		service := NewAttestationService(t.Context(), f.store, attPool, f.clock, f.synced, &f.config,
			s.netCfg, beaconevents.NewEventEmitter(), NewBatchSignatureVerifier(t.Context(), nil))
		msg, err := service.DecodeGossipMessage("peer", wire, clparams.ElectraVersion)
		require.NoError(t, err)
		msg.ImmediateProcess = true
		return service.ProcessMessage(t.Context(), &s.subnet, msg)
	}
	require.NoError(t, process())
	require.NoError(t, process())
}

func TestStallValidationPreservesAttestationSlotWindow(t *testing.T) {
	saveSignatureGlobals(t)
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		return true, nil
	})
	f := newStallValidationFixture(t, clparams.ElectraVersion)
	width := f.config.SlotsPerEpoch
	headEpoch := state.Epoch(f.anchor)
	target := solid.Checkpoint{Epoch: headEpoch + 1, Root: f.anchorRoot}
	slot := (headEpoch+2)*width - 1
	currentSlot := (headEpoch + 3) * width
	f.store.MarkStallObserved(currentSlot, f.store.HighestSeen())
	require.True(t, f.store.StallObserved(currentSlot))
	s := newStallAttestationSetup(t, f, slot, target)
	s.netCfg.AttestationPropagationSlotRange = width + 1
	attPool := mock_services.NewMockAggregationPool(gomock.NewController(t))
	attPool.EXPECT().AddVerifiedAttestation(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	f.clock.EXPECT().GetEpochAtSlot(slot).Return(target.Epoch).Times(1)
	f.clock.EXPECT().GetCurrentSlot().Return(currentSlot).Times(1)
	service := NewAttestationService(t.Context(), f.store, attPool, f.clock, f.synced, &f.config,
		s.netCfg, beaconevents.NewEventEmitter(), NewBatchSignatureVerifier(t.Context(), nil))
	s.att.Signature = common.Bytes96{1}
	msg := &AttestationForGossip{SingleAttestation: s.att, ImmediateProcess: true}
	require.NoError(t, service.ProcessMessage(t.Context(), &s.subnet, msg))
}

func TestStallValidationRejectsStaleAggregate(t *testing.T) {
	saveSignatureGlobals(t)
	verifyCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		verifyCalls++
		return true, nil
	})
	for _, test := range []struct {
		name      string
		clock     uint64
		target    uint64
		wantError bool
	}{
		{
			name:      "stale within the stall horizon",
			clock:     5,
			target:    3,
			wantError: true,
		},
		{
			name:   "wall-clock previous epoch",
			clock:  5,
			target: 4,
		},
		{
			name:   "wall-clock current epoch",
			clock:  4,
			target: 4,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			verifyCalls = 0
			f := newStallValidationFixture(t, clparams.ElectraVersion)
			width := f.config.SlotsPerEpoch
			headEpoch := state.Epoch(f.anchor)
			clockSlot := (headEpoch + test.clock) * width
			target := solid.Checkpoint{Epoch: headEpoch + test.target, Root: f.anchorRoot}
			slot := target.Epoch * width
			f.store.MarkStallObserved(clockSlot, f.store.HighestSeen())
			require.True(t, f.store.StallObserved(clockSlot))
			s := newStallAttestationSetup(t, f, slot, target)
			committee, err := s.advanced.GetBeaconCommitee(slot, 0)
			require.NoError(t, err)
			aggregate, err := s.att.ToAttestation(0, len(committee), int(f.config.MaxCommitteesPerSlot), &f.config)
			require.NoError(t, err)
			signed := &cltypes.SignedAggregateAndProof{
				Message: &cltypes.AggregateAndProof{
					AggregatorIndex: s.att.AttesterIndex,
					Aggregate:       aggregate,
					SelectionProof:  common.Bytes96{1},
				},
				Signature: common.Bytes96{1},
			}
			signed.SetVersion(clparams.ElectraVersion)
			wire, err := signed.EncodeSSZ(nil)
			require.NoError(t, err)
			service := NewAggregateAndProofService(
				t.Context(), f.synced, f.store, f.clock, &f.config, pool.NewOperationsPool(&f.config),
				true, NewBatchSignatureVerifier(t.Context(), nil),
			)
			decoded, err := service.DecodeGossipMessage("peer", wire, clparams.ElectraVersion)
			require.NoError(t, err)
			decoded.ImmediateProcess = true
			f.clock.EXPECT().GetCurrentSlot().Return(clockSlot).Times(1)
			err = service.ProcessMessage(t.Context(), nil, decoded)
			if test.wantError {
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorContains(t, err, "epoch outside validation range")
				require.Zero(t, verifyCalls, "stale aggregate must not verify its signature")
				return
			}
			require.NoError(t, err)
			require.NotZero(t, verifyCalls)
		})
	}
}

func TestStallHorizonSkipsSignatureVerification(t *testing.T) {
	saveSignatureGlobals(t)
	verifyCalls := 0
	blsVerifyMultipleSignatures = withoutDecompressed(func([][]byte, [][]byte, [][]byte) (bool, error) {
		verifyCalls++
		return true, nil
	})
	f := newStallValidationFixture(t, clparams.ElectraVersion)
	width := f.config.SlotsPerEpoch
	horizon := forkchoice.StallHorizonEpoch(state.Epoch(f.anchor))
	target := solid.Checkpoint{Epoch: horizon + 1, Root: f.anchorRoot}
	slot := target.Epoch * width
	f.store.MarkStallObserved(slot, f.store.HighestSeen())
	require.True(t, f.store.StallObserved(slot))
	s := newStallAttestationSetup(t, f, slot, target)
	s.att.Signature = common.Bytes96{1}
	wire, err := s.att.EncodeSSZ(nil)
	require.NoError(t, err)

	attPool := mock_services.NewMockAggregationPool(gomock.NewController(t))
	f.clock.EXPECT().GetEpochAtSlot(slot).Return(target.Epoch).Times(1)
	f.clock.EXPECT().GetCurrentSlot().Return(slot).Times(1)
	service := NewAttestationService(t.Context(), f.store, attPool, f.clock, f.synced, &f.config,
		s.netCfg, beaconevents.NewEventEmitter(), NewBatchSignatureVerifier(t.Context(), nil))
	msg, err := service.DecodeGossipMessage("peer", wire, clparams.ElectraVersion)
	require.NoError(t, err)
	msg.ImmediateProcess = true
	err = service.ProcessMessage(t.Context(), &s.subnet, msg)
	require.ErrorIs(t, err, ErrIgnore)
	require.Zero(t, verifyCalls, "past-horizon stall attestation must not verify its signature")
}
