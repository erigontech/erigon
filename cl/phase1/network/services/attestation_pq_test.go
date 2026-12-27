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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	leanpq "leanvm.org/go"

	mockAggregation "github.com/erigontech/erigon/cl/aggregation/mock_services"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// pqGossipFixture is a PQ head state at slot 2 with 64 validators, so each slot of epoch 0 has one committee of 2
// validators. The members of the slot 1 committee have XMSS keys.
type pqGossipFixture struct {
	cfg        *clparams.BeaconChainConfig
	headState  *state.CachingBeaconState
	committee  []uint64
	keys       map[uint64]*leanpq.XmssSecretKey
	data       *solid.AttestationData
	fc         *mock_services.ForkChoiceStorageMock
	syncedData *synced_data.SyncedDataManager
	clock      eth_clock.EthereumClock
}

func newPQGossipFixture(t *testing.T) *pqGossipFixture {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	s.SetFork(&cltypes.Fork{PreviousVersion: pqForkVersion, CurrentVersion: pqForkVersion})
	require.NoError(t, s.SetSlot(2))
	newValidator := func() solid.Validator {
		v := solid.NewValidatorPQ()
		v.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		return v
	}
	for range 64 {
		require.NoError(t, s.AddValidator(newValidator(), cfg.MaxEffectiveBalance))
	}
	require.NoError(t, state.InitializeAttestingSets(s))
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	require.Len(t, committee, 2)
	f := &pqGossipFixture{cfg: &cfg, headState: s, keys: make(map[uint64]*leanpq.XmssSecretKey)}
	for i, index := range committee {
		key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{byte(i + 1)}, 0, 0)
		require.NoError(t, err)
		t.Cleanup(key.Close)
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[8:], pubkey[:])
		v := newValidator()
		v.SetPublicKey(padded)
		s.SetValidatorAtIndex(int(index), v)
		f.committee = append(f.committee, uint64(index))
		f.keys[uint64(index)] = key
	}
	target := solid.Checkpoint{Epoch: 0, Root: common.Hash{0x02}}
	f.data = &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x01}, Target: target}
	f.fc = &mock_services.ForkChoiceStorageMock{
		Headers:                map[common.Hash]*cltypes.BeaconBlockHeader{f.data.BeaconBlockRoot: {Slot: 0}},
		Ancestors:              map[uint64]forkchoice.ForkChoiceNode{0: {Root: target.Root}},
		FinalizedCheckpointVal: target,
	}
	f.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, f.syncedData.OnHeadState(s))
	f.clock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-2*cfg.SecondsPerSlot-1, common.Hash{}, &cfg)
	return f
}

func (f *pqGossipFixture) signingRoot(t *testing.T, obj interface{ HashSSZ() ([32]byte, error) }, domainType [4]byte) [32]byte {
	t.Helper()
	domain, err := fork.ComputeDomainAtEpoch(f.cfg, domainType, 0, f.headState.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(obj, domain)
	require.NoError(t, err)
	return root
}

func (f *pqGossipFixture) sign(t *testing.T, validatorIndex uint64, message [32]byte) leanpq.XmssSignature {
	t.Helper()
	sig, err := f.keys[validatorIndex].Sign(pq.SigningMessage(message), 0)
	require.NoError(t, err)
	return sig
}

func (f *pqGossipFixture) attestationService(t *testing.T) (AttestationService, *pool.PQAttestationPool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	// The pool keeps BLS aggregates, so a PQ attestation must not reach it.
	aggregationPool := mockAggregation.NewMockAggregationPool(gomock.NewController(t))
	pqPool := pool.NewPQAttestationPool()
	return NewAttestationService(ctx, f.fc, aggregationPool, pqPool, f.clock, f.syncedData, f.cfg, &netCfg,
		beaconevents.NewEventEmitter(), NewBatchSignatureVerifier(ctx, nil), false), pqPool
}

type claimingSyncedData struct {
	synced_data.SyncedData
	claim func()
}

func (s claimingSyncedData) ViewHeadStateForEpoch(epoch uint64, fn synced_data.ViewHeadStateWithIdentityFn) error {
	s.claim()
	return s.SyncedData.ViewHeadStateForEpoch(epoch, fn)
}

func TestAttestationServicePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	subnet := subnets.ComputeSubnetForAttestation(1, f.data.Slot, 0, f.cfg.SlotsPerEpoch, netCfg.AttestationSubnetCount)
	attester := f.committee[1]
	message := f.signingRoot(t, f.data, f.cfg.DomainBeaconAttester)
	newAttestation := func(sig leanpq.XmssSignature) *AttestationForGossip {
		single := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: f.data, XMSSSignature: sig[:]}
		return &AttestationForGossip{SingleAttestation: single, ImmediateProcess: true}
	}

	recordingService := func(t *testing.T) (*attestationService, *pool.PQAttestationPool, *attestedRootRecorder) {
		t.Helper()
		created, pqPool := f.attestationService(t)
		service := created.(*attestationService)
		votes := &attestedRootRecorder{ForkChoiceStorageMock: f.fc}
		service.forkchoiceStore = votes
		return service, pqPool, votes
	}

	t.Run("valid signature", func(t *testing.T) {
		service, pqPool, votes := recordingService(t)
		zero := uint64(0)
		att := newAttestation(f.sign(t, attester, message))
		require.NoError(t, service.ProcessMessage(t.Context(), &zero, att))
		require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), ErrIgnore)
		require.Equal(t, []common.Hash{f.data.BeaconBlockRoot}, votes.recorded())
		require.Equal(t, []uint64{attester}, votes.voters)
	})
	t.Run("signature of another validator", func(t *testing.T) {
		service, _, votes := recordingService(t)
		zero := uint64(0)
		att := newAttestation(f.sign(t, f.committee[0], message))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), pq.ErrInvalidSignature)
		require.Empty(t, votes.recorded())
	})
	for _, tc := range []struct {
		name      string
		blockSlot uint64
		voters    []uint64
	}{
		{"block of the slot of the vote counts", f.data.Slot, []uint64{attester}},
		{"block newer than the vote does not count", f.data.Slot + 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := f.fc.Headers[f.data.BeaconBlockRoot]
			t.Cleanup(func() { f.fc.Headers[f.data.BeaconBlockRoot] = header })
			f.fc.Headers[f.data.BeaconBlockRoot] = &cltypes.BeaconBlockHeader{Slot: tc.blockSlot}
			service, pqPool, votes := recordingService(t)
			zero := uint64(0)
			att := newAttestation(f.sign(t, attester, message))
			require.NoError(t, service.ProcessMessage(t.Context(), &zero, att))
			require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())
			require.Equal(t, tc.voters, votes.voters)
		})
	}
	t.Run("vote that loses the claim does not count", func(t *testing.T) {
		service, pqPool, votes := recordingService(t)
		service.syncedDataManager = claimingSyncedData{SyncedData: f.syncedData, claim: func() {
			service.validatorVotes.claim(attester, f.data.Target.Epoch)
		}}
		zero := uint64(0)
		att := newAttestation(f.sign(t, attester, message))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &zero, att), ErrAttestationAlreadySeen)
		require.Empty(t, pqPool.Singles())
		require.Empty(t, votes.recorded())
	})
	t.Run("wrong subnet rejected at izar", func(t *testing.T) {
		service, _ := f.attestationService(t)
		wrongSubnet := uint64(1)
		att := newAttestation(f.sign(t, attester, message))
		err := service.ProcessMessage(t.Context(), &wrongSubnet, att)
		require.ErrorContains(t, err, "wrong subnet")
	})
	t.Run("slot mapping uses single subnet at izar", func(t *testing.T) {
		service, pqPool := f.attestationService(t)
		// Slot 1 gives subnet 1 with 64 subnets; at Izar it must map to subnet 0.
		require.Equal(t, uint64(1), subnet)
		zero := uint64(0)
		att := newAttestation(f.sign(t, attester, message))
		require.NoError(t, service.ProcessMessage(t.Context(), &zero, att))
		require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.Singles())
	})
	t.Run("target epoch older than head previous epoch ignored unless the block failed validation", func(t *testing.T) {
		service, _ := f.attestationService(t)
		headCopy, err := f.headState.Copy()
		require.NoError(t, err)
		require.NoError(t, headCopy.SetSlot(2*f.cfg.SlotsPerEpoch))
		require.NoError(t, f.syncedData.OnHeadState(headCopy))
		// Clock at epoch 1 allows epoch 0 as previous epoch, while head is already at epoch 2.
		f.clock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-f.cfg.SlotsPerEpoch*f.cfg.SecondsPerSlot-1, common.Hash{}, f.cfg)
		service.(*attestationService).ethClock = f.clock
		f.fc.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
			t.Fatal("must not build target checkpoint state")
			return nil, 0, nil
		}
		att := newAttestation(f.sign(t, attester, message))
		zero := uint64(0)
		err = service.ProcessMessage(t.Context(), &zero, att)
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "older than head state's previous epoch")

		delete(f.fc.Headers, f.data.BeaconBlockRoot)
		f.fc.InvalidBlocks = map[common.Hash]struct{}{f.data.BeaconBlockRoot: {}}
		err = service.ProcessMessage(t.Context(), &zero, att)
		require.NotErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "failed validation")
	})
}

// Validators do not aggregate from Izar, so an aggregate is rejected.
func TestAggregateAndProofServiceRejectsIzarAggregate(t *testing.T) {
	f := newPQGossipFixture(t)
	committeeBits := solid.NewBitVector(int(f.cfg.MaxCommitteesPerSlot))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	message := &cltypes.AggregateAndProof{AggregatorIndex: f.committee[0], Aggregate: &solid.Attestation{
		Data:            f.data,
		CommitteeBits:   committeeBits,
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(f.cfg.MaxValidatorsPerCommittee*f.cfg.MaxCommitteesPerSlot)),
	}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	opPool := pool.NewOperationsPool(f.cfg)
	service := NewAggregateAndProofService(ctx, f.syncedData, f.fc, f.clock, f.cfg, &clparams.NetworkConfig{}, opPool, false, NewBatchSignatureVerifier(ctx, nil), false)
	err := service.ProcessMessage(t.Context(), nil, &SignedAggregateAndProofForGossip{
		SignedAggregateAndProof: &cltypes.SignedAggregateAndProof{Message: message},
		ImmediateProcess:        true,
	})
	require.ErrorContains(t, err, "izar has no aggregates")
}
