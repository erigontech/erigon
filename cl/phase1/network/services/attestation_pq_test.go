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
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/subnets"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/cl/validator/pq_aggregator"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// pqGossipFixture is a PQ head state at slot 2 with 64 validators, so each slot of epoch 0 has one committee of 2
// validators. The members of the slot 1 committee have XMSS keys, and the first of them is its only aggregator.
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
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0, 0
	s := state.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	pqForkVersion := utils.Uint32ToBytes4(uint32(cfg.PQForkVersion))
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
	committee, err := s.GetBeaconCommitee(1, 0)
	require.NoError(t, err)
	require.Len(t, committee, 2)
	f := &pqGossipFixture{cfg: &cfg, headState: s, keys: make(map[uint64]*leanpq.XmssSecretKey)}
	for i, index := range committee {
		key, err := leanpq.XmssSecretKeyFromSeed([32]byte{byte(i + 1)})
		require.NoError(t, err)
		t.Cleanup(key.Close)
		pubkey, err := key.PublicKey()
		require.NoError(t, err)
		var padded common.Bytes48
		copy(padded[16:], pubkey[:])
		v := newValidator()
		v.SetPublicKey(padded)
		s.SetValidatorAtIndex(int(index), v)
		f.committee = append(f.committee, uint64(index))
		f.keys[uint64(index)] = key
	}
	window := solid.NewAggregationCommitteeWindow(int((2 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{}}})
	}
	window.Set(int(cfg.SlotsPerEpoch)+1, &solid.AggregationCommittees{Committees: [][]uint64{{f.committee[0]}}})
	s.SetAggregationCommitteeWindow(window)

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

func (f *pqGossipFixture) sign(t *testing.T, validatorIndex uint64, message [32]byte, leafIndex uint64) leanpq.XmssSignature {
	t.Helper()
	sig, err := f.keys[validatorIndex].Sign(message, uint32(leafIndex))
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

func TestAttestationServicePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	subnet := subnets.ComputeSubnetForAttestation(1, f.data.Slot, 0, f.cfg.SlotsPerEpoch, f.cfg.AttestationSubnetCountPQ)
	attester := f.committee[1]
	message := f.signingRoot(t, f.data, f.cfg.DomainBeaconAttester)
	newAttestation := func(sig leanpq.XmssSignature) *AttestationForGossip {
		single := &solid.SingleAttestation{CommitteeIndex: 0, AttesterIndex: attester, Data: f.data, XMSSSignature: sig[:]}
		return &AttestationForGossip{SingleAttestation: single, ImmediateProcess: true}
	}

	t.Run("valid signature", func(t *testing.T) {
		service, pqPool := f.attestationService(t)
		att := newAttestation(f.sign(t, attester, message, pqcrypto.AttestationLeafIndex(0)))
		require.NoError(t, service.ProcessMessage(t.Context(), &subnet, att))
		require.Equal(t, []*solid.SingleAttestation{att.SingleAttestation}, pqPool.SingleAttestations(f.data.Slot, 0))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &subnet, att), ErrIgnore)
	})
	t.Run("signature at another leaf", func(t *testing.T) {
		service, pqPool := f.attestationService(t)
		att := newAttestation(f.sign(t, attester, message, pqcrypto.AttestationLeafIndex(1)))
		err := service.ProcessMessage(t.Context(), &subnet, att)
		require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
		require.NotErrorIs(t, err, ErrIgnore)
		require.Empty(t, pqPool.SingleAttestations(f.data.Slot, 0))
	})
	t.Run("signature of another validator", func(t *testing.T) {
		service, _ := f.attestationService(t)
		att := newAttestation(f.sign(t, f.committee[0], message, pqcrypto.AttestationLeafIndex(0)))
		require.ErrorIs(t, service.ProcessMessage(t.Context(), &subnet, att), pqcrypto.ErrInvalidSignature)
	})
}

func TestAggregateAndProofServicePQ(t *testing.T) {
	f := newPQGossipFixture(t)
	committeeBits := solid.NewBitVector(int(f.cfg.MaxCommitteesPerSlotPQ))
	require.NoError(t, committeeBits.SetBitAt(0, true))
	aggregate := &solid.Attestation{
		Data:          f.data,
		CommitteeBits: committeeBits,
		// both members of the committee, then the length bit
		AggregationBits: solid.BitlistFromBytes([]byte{0b111}, int(f.cfg.MaxValidatorsPerCommittee*f.cfg.MaxCommitteesPerSlotPQ)),
	}
	attestationMessage := f.signingRoot(t, f.data, f.cfg.DomainBeaconAttester)
	signed := make([]leanpq.XmssSignedMessage, 0, len(f.committee))
	for _, index := range f.committee {
		pubkey, err := f.keys[index].PublicKey()
		require.NoError(t, err)
		sig := f.sign(t, index, attestationMessage, pqcrypto.AttestationLeafIndex(0))
		signed = append(signed, leanpq.XmssSignedMessage{PublicKey: pubkey, Message: attestationMessage, Signature: sig})
	}
	require.NoError(t, leanpq.Setup(0))
	proofAggregate, err := leanpq.AggregateSignatures(nil, signed, nil)
	require.NoError(t, err)
	defer proofAggregate.Close()
	proof, err := proofAggregate.Bytes()
	require.NoError(t, err)

	aggregatorLeaf := pqcrypto.SlotLeafIndex(f.data.Slot, pqcrypto.LeafOffsetAggregateAndProof)
	newAggregate := func(aggregatorIndex uint64, proof []byte, signer uint64, leafIndex uint64) *SignedAggregateAndProofForGossip {
		message := &cltypes.AggregateAndProof{AggregatorIndex: aggregatorIndex, Aggregate: aggregate}
		message.SetVersion(clparams.PQVersion)
		require.NoError(t, message.Proof.SetBytes(proof))
		sig := f.sign(t, signer, f.signingRoot(t, message, f.cfg.DomainAggregateAndProof), leafIndex)
		signedAggregate := &cltypes.SignedAggregateAndProof{Message: message, XMSSSignature: sig[:]}
		signedAggregate.SetVersion(clparams.PQVersion)
		return &SignedAggregateAndProofForGossip{SignedAggregateAndProof: signedAggregate, ImmediateProcess: true}
	}
	newServiceWithPool := func(t *testing.T) (AggregateAndProofService, *pool.PQAttestationPool) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		opPool := pool.NewOperationsPool(f.cfg)
		return NewAggregateAndProofService(ctx, f.syncedData, f.fc, f.clock, f.cfg, &clparams.NetworkConfig{}, opPool, false, NewBatchSignatureVerifier(ctx, nil), false), opPool.PQAttestations
	}
	newService := func(t *testing.T) AggregateAndProofService {
		service, _ := newServiceWithPool(t)
		return service
	}
	aggregator, other := f.committee[0], f.committee[1]

	t.Run("valid aggregate", func(t *testing.T) {
		service, pqPool := newServiceWithPool(t)
		msg := newAggregate(aggregator, proof, aggregator, aggregatorLeaf)
		require.NoError(t, service.ProcessMessage(t.Context(), nil, msg))
		require.Equal(t, []pool.PQAggregate{{Attestation: aggregate, Proof: proof}}, pqPool.Aggregates())
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, msg), ErrIgnore)
	})
	t.Run("aggregate covered by a kept aggregate", func(t *testing.T) {
		service, pqPool := newServiceWithPool(t)
		added, err := pqPool.AddAggregate(pool.PQAggregate{Attestation: aggregate, Proof: []byte{1}})
		require.NoError(t, err)
		require.True(t, added)
		err = service.ProcessMessage(t.Context(), nil, newAggregate(aggregator, proof, aggregator, aggregatorLeaf))
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorIs(t, err, ErrAggregateCovered)
	})
	t.Run("aggregator outside the aggregation committee", func(t *testing.T) {
		err := newService(t).ProcessMessage(t.Context(), nil, newAggregate(other, proof, other, aggregatorLeaf))
		require.ErrorIs(t, err, errNotAggregator)
	})
	t.Run("aggregator signature at another leaf", func(t *testing.T) {
		err := newService(t).ProcessMessage(t.Context(), nil, newAggregate(aggregator, proof, aggregator, aggregatorLeaf+1))
		require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("aggregator signature of another validator", func(t *testing.T) {
		err := newService(t).ProcessMessage(t.Context(), nil, newAggregate(aggregator, proof, other, aggregatorLeaf))
		require.ErrorIs(t, err, pqcrypto.ErrInvalidSignature)
	})
	t.Run("invalid proof", func(t *testing.T) {
		flipped := append([]byte(nil), proof...)
		flipped[len(flipped)/2] ^= 1
		err := newService(t).ProcessMessage(t.Context(), nil, newAggregate(aggregator, flipped, aggregator, aggregatorLeaf))
		require.ErrorIs(t, err, pqcrypto.ErrInvalidProof)
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("telemetry of a valid aggregate", func(t *testing.T) {
		service, pqPool := newServiceWithPool(t)
		ctx, attempt, processed := receiveAggregate(t)
		require.NoError(t, service.ProcessMessage(ctx, nil, newAggregate(aggregator, proof, aggregator, aggregatorLeaf)))
		// A block proof that passes this aggregate on names its gossip message.
		require.Equal(t, []pool.PQAggregate{{Attestation: aggregate, Proof: proof, Topic: "/eth2/e0770090/beacon_aggregate_and_proof/ssz_snappy", GossipID: "id"}}, pqPool.Aggregates())
		attempt.End(telemetry.Accepted)
		record := processed()
		require.Equal(t, "accepted", record["pq.outcome"].AsString())
		require.Equal(t, "inserted", record["pq.pool_outcome"].AsString())
		require.Equal(t, "validation", record["pq.decision_stage"].AsString())
		require.Contains(t, record, "pq.proof_verify_ns")
		require.Equal(t, int64(2), mapField(t, mapField(t, record["pq.vote"], "committee"), "members").AsInt64())
	})
	t.Run("telemetry of a covered aggregate", func(t *testing.T) {
		service, pqPool := newServiceWithPool(t)
		added, err := pqPool.AddAggregate(pool.PQAggregate{Attestation: aggregate, Proof: []byte{1}})
		require.NoError(t, err)
		require.True(t, added)
		ctx, attempt, processed := receiveAggregate(t)
		require.ErrorIs(t, service.ProcessMessage(ctx, nil, newAggregate(aggregator, proof, aggregator, aggregatorLeaf)), ErrIgnore)
		attempt.End(telemetry.Ignored)
		record := processed()
		require.Equal(t, "ignored", record["pq.outcome"].AsString())
		require.Equal(t, "already_covered", record["pq.reason"].AsString())
		require.Equal(t, "precheck", record["pq.decision_stage"].AsString())
	})
	t.Run("telemetry of an aggregate for an unknown block", func(t *testing.T) {
		service := newService(t)
		msg := newAggregate(aggregator, proof, aggregator, aggregatorLeaf)
		data := *f.data
		data.BeaconBlockRoot = common.Hash{0xde, 0xad}
		msg.SignedAggregateAndProof.Message.Aggregate = &solid.Attestation{Data: &data, CommitteeBits: committeeBits, AggregationBits: aggregate.AggregationBits}
		msg.ImmediateProcess = false
		ctx, attempt, processed := receiveAggregate(t)
		require.ErrorIs(t, service.ProcessMessage(ctx, nil, msg), ErrIgnore)
		attempt.End(telemetry.Ignored)
		record := processed()
		require.Equal(t, "deferred", record["pq.outcome"].AsString())
		require.Equal(t, "missing_state", record["pq.reason"].AsString())
		require.Equal(t, "accepted", mapField(t, record["pq.admission"], "outcome").AsString())
	})
	t.Run("aggregation committee from the target state", func(t *testing.T) {
		f.fc.HeadLacksTargetShuffling = true
		f.fc.TargetBeaconCommitteeFn = func(solid.Checkpoint, uint64, uint64, func() bool) ([]uint32, uint64, error) {
			return []uint32{uint32(f.committee[0]), uint32(f.committee[1])}, 1, nil
		}
		f.fc.TargetAggregationCommitteeFn = func(target solid.Checkpoint, slot, committeeIndex uint64) ([]uint64, error) {
			require.Equal(t, f.data.Target, target)
			require.Equal(t, f.data.Slot, slot)
			require.Zero(t, committeeIndex)
			return []uint64{other}, nil
		}
		service := newService(t)
		require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, newAggregate(aggregator, proof, aggregator, aggregatorLeaf)), errNotAggregator)
		require.NoError(t, service.ProcessMessage(t.Context(), nil, newAggregate(other, proof, other, aggregatorLeaf)))
	})
}

// The aggregate the local aggregator builds, signed by the aggregator, passes aggregate gossip validation.
func TestPQAggregatorAggregatePassesGossip(t *testing.T) {
	f := newPQGossipFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	opPool := pool.NewOperationsPool(f.cfg)
	attestationMessage := f.signingRoot(t, f.data, f.cfg.DomainBeaconAttester)
	for _, index := range f.committee {
		sig := f.sign(t, index, attestationMessage, pqcrypto.AttestationLeafIndex(0))
		require.True(t, opPool.PQAttestations.AddSingle(&solid.SingleAttestation{AttesterIndex: index, Data: f.data, XMSSSignature: sig[:]}))
	}
	aggregator := f.committee[0]
	aggregatorService := pq_aggregator.NewService(ctx, f.cfg, f.clock, f.syncedData, opPool.PQAttestations)
	require.NoError(t, aggregatorService.AddDuty(f.data.Slot, 0, aggregator))
	dataRoot, err := f.data.HashSSZ()
	require.NoError(t, err)
	aggregate, err := aggregatorService.Aggregate(t.Context(), f.data.Slot, 0, dataRoot)
	require.NoError(t, err)
	require.NotNil(t, aggregate)

	message := &cltypes.AggregateAndProof{AggregatorIndex: aggregator, Aggregate: aggregate.Attestation}
	message.SetVersion(clparams.PQVersion)
	require.NoError(t, message.Proof.SetBytes(aggregate.Proof))
	sig := f.sign(t, aggregator, f.signingRoot(t, message, f.cfg.DomainAggregateAndProof), pqcrypto.SlotLeafIndex(f.data.Slot, pqcrypto.LeafOffsetAggregateAndProof))
	signed := &cltypes.SignedAggregateAndProof{Message: message, XMSSSignature: sig[:]}
	signed.SetVersion(clparams.PQVersion)
	service := NewAggregateAndProofService(ctx, f.syncedData, f.fc, f.clock, f.cfg, &clparams.NetworkConfig{}, opPool, false, NewBatchSignatureVerifier(ctx, nil), false)
	require.NoError(t, service.ProcessMessage(t.Context(), nil, &SignedAggregateAndProofForGossip{SignedAggregateAndProof: signed, ImmediateProcess: true}))
	require.Equal(t, []pool.PQAggregate{*aggregate}, opPool.PQAttestations.Aggregates())
}
