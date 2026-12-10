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

package pq_aggregator

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/pqcrypto"
	"github.com/erigontech/erigon/common"
)

func (f *fixture) blockProofs(t *testing.T, isLocal func(uint64) bool) *BlockProofs {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	b := NewBlockProofs(ctx, f.cfg, f.ethClock, f.syncedData, f.pool, isLocal)
	b.now, b.waitUntil = f.clock.Now, f.clock.waitUntil
	return b
}

// slotKeys copies the keys of the slot 1 committee to the members of the committee at slot, and returns those members.
func (f *fixture) slotKeys(t *testing.T, slot uint64) []uint64 {
	t.Helper()
	members, err := f.headState.GetBeaconCommitee(slot, 0)
	require.NoError(t, err)
	var committee []uint64
	for i, member := range members {
		index := uint64(member)
		keyed, err := f.headState.ValidatorForValidatorIndex(int(f.committee[i]))
		require.NoError(t, err)
		v := solid.NewValidatorPQ()
		v.SetEffectiveBalance(f.cfg.MaxEffectiveBalance)
		v.SetExitEpoch(f.cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(f.cfg.FarFutureEpoch)
		v.SetPublicKey(keyed.PublicKey())
		f.headState.SetValidatorAtIndex(int(index), v)
		f.keys[index] = f.keys[f.committee[i]]
		committee = append(committee, index)
	}
	require.NoError(t, f.syncedData.OnHeadState(f.headState))
	return committee
}

// addAggregate proves the votes of the members of committee 0 at the given positions and adds the aggregate to the pool,
// as a gossip message with the pool size before the insert as its ID.
func (f *fixture) addAggregate(t *testing.T, data *solid.AttestationData, committee []uint64, positions ...int) {
	t.Helper()
	domain, err := fork.ComputeDomainAtEpoch(f.cfg, f.cfg.DomainBeaconAttester, data.Target.Epoch, f.headState.GenesisValidatorsRoot())
	require.NoError(t, err)
	message, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)
	bits := make([]byte, len(committee)/8+1)
	bits[len(committee)/8] |= 1 << (len(committee) % 8)
	var signatures [][]byte
	for _, position := range positions {
		bits[position/8] |= 1 << (position % 8)
		sig, err := f.keys[committee[position]].Sign(message, uint32(pqcrypto.AttestationLeafIndex(data.Target.Epoch)))
		require.NoError(t, err)
		signatures = append(signatures, sig[:])
	}
	att := f.attestation(data, bits)
	statements, err := state.GetAttestationStatements(f.headState, att)
	require.NoError(t, err)
	proof, err := pqcrypto.ProveAggregates(statements, [][][]byte{signatures})
	require.NoError(t, err)
	added, err := f.pool.AddAggregate(pool.PQAggregate{Attestation: att, Proof: proof, Topic: testAggregateTopic, GossipID: strconv.Itoa(len(f.pool.Aggregates()))})
	require.NoError(t, err)
	require.True(t, added)
}

func (f *fixture) attestation(data *solid.AttestationData, bits []byte) *solid.Attestation {
	committeeBits := solid.NewBitVector(int(f.cfg.MaxCommitteesPerSlotPQ))
	_ = committeeBits.SetBitAt(0, true)
	return &solid.Attestation{
		Data:            data,
		CommitteeBits:   committeeBits,
		AggregationBits: solid.BitlistFromBytes(bits, int(f.cfg.MaxValidatorsPerCommittee*f.cfg.MaxCommitteesPerSlotPQ)),
	}
}

func (f *fixture) proposalState(t *testing.T, slot uint64) *state.CachingBeaconState {
	t.Helper()
	s, err := f.headState.Copy()
	require.NoError(t, err)
	require.NoError(t, s.SetSlot(slot))
	for range s.ValidatorLength() {
		s.AddCurrentEpochParticipationFlags(0)
		s.AddPreviousEpochParticipationFlags(0)
	}
	return s
}

// requireProcessStark checks the proof as the spec process_stark does.
func requireProcessStark(t *testing.T, s *state.CachingBeaconState, attestations []*solid.Attestation, proof []byte) {
	t.Helper()
	var statements []pqcrypto.Statement
	for _, att := range attestations {
		attestationStatements, err := state.GetAttestationStatements(s, att)
		require.NoError(t, err)
		statements = append(statements, attestationStatements...)
	}
	require.NoError(t, pqcrypto.VerifyAggregates(statements, proof))
	require.LessOrEqual(t, uint64(len(proof)), s.BeaconConfig().MaxStarkProofSize)
}

func dataRoots(t *testing.T, attestations []*solid.Attestation) []common.Hash {
	t.Helper()
	var roots []common.Hash
	for _, att := range attestations {
		root, err := att.Data.HashSSZ()
		require.NoError(t, err)
		roots = append(roots, root)
	}
	return roots
}

func TestWidestAggregatesPerCommittee(t *testing.T) {
	f := newFixture(t)
	other := &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x03}, Target: f.data.Target}
	later := &solid.AttestationData{Slot: 2, BeaconBlockRoot: common.Hash{0x01}, Target: f.data.Target}
	aggregates := []pool.PQAggregate{
		{Attestation: f.attestation(f.data, []byte{0b101}), Proof: []byte{1}},
		{Attestation: f.attestation(other, []byte{0b110}), Proof: []byte{2}},
		{Attestation: f.attestation(f.data, []byte{0b111}), Proof: []byte{3}},
		{Attestation: f.attestation(later, []byte{0b111}), Proof: []byte{4}},
	}
	votes, validators := widestAggregates(aggregates, 1, 16)
	require.Equal(t, uint64(3), validators)
	require.Len(t, votes, 2)
	require.Equal(t, f.data, votes[0].data)
	require.Equal(t, []pool.PQAggregate{aggregates[2]}, votes[0].aggregates)
	require.Equal(t, other, votes[1].data)

	// A block holds at most MAX_ATTESTATIONS_PQ attestations, so the votes with the most validators are kept.
	votes, validators = widestAggregates(aggregates, 1, 1)
	require.Equal(t, uint64(2), validators)
	require.Len(t, votes, 1)
	require.Equal(t, f.data, votes[0].data)
}

func TestBlockProofPassesProcessStark(t *testing.T) {
	f := newFixture(t)
	slot2 := f.slotKeys(t, 2)
	other := &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x03}, Target: f.data.Target}
	later := &solid.AttestationData{Slot: 2, BeaconBlockRoot: common.Hash{0x04}, Target: f.data.Target}
	f.addAggregate(t, f.data, f.committee, 0)
	f.addAggregate(t, f.data, f.committee, 0, 1)
	f.addAggregate(t, other, f.committee, 1)
	f.addAggregate(t, later, slot2, 0)
	// A vote with another source would make process_attestation fail for the whole slot proof.
	wrongSource := &solid.AttestationData{Slot: 1, BeaconBlockRoot: common.Hash{0x05}, Source: solid.Checkpoint{Root: common.Hash{0x09}}, Target: f.data.Target}
	f.addAggregate(t, wrongSource, f.committee, 0, 1)

	b := f.blockProofs(t, func(uint64) bool { return true })
	deadline := f.clock.Now().Add(time.Minute)
	require.NoError(t, b.build(1))
	require.NoError(t, b.build(2))
	built := b.slotProofs[1]
	// No new voters, so the slot proof is not built again.
	require.NoError(t, b.build(1))
	require.Same(t, built, b.slotProofs[1])

	// A vote is included from MIN_ATTESTATION_INCLUSION_DELAY_PQ slots after its slot.
	s := f.proposalState(t, 3)
	attestations, proof, err := b.Pack(s, common.Hash{}, deadline)
	require.NoError(t, err)
	require.Equal(t, []common.Hash{f.dataRoot(t), dataRoots(t, []*solid.Attestation{{Data: other}})[0]}, dataRoots(t, attestations))
	requireProcessStark(t, s, attestations, proof)

	s = f.proposalState(t, 4)
	attestations, proof, err = b.Pack(s, common.Hash{}, deadline)
	require.NoError(t, err)
	require.Len(t, attestations, 3)
	require.Equal(t, later, attestations[2].Data)
	requireProcessStark(t, s, attestations, proof)

	// When the joined proof does not fit, the vote slot proof with the higher reward goes alone.
	maxProofSize := f.cfg.MaxStarkProofSize
	f.cfg.MaxStarkProofSize = uint64(max(len(b.slotProofs[1].proof), len(b.slotProofs[2].proof)))
	require.Greater(t, len(proof), int(f.cfg.MaxStarkProofSize))
	attestations, proof, err = b.Pack(s, common.Hash{}, deadline)
	require.NoError(t, err)
	require.Len(t, attestations, 2)
	require.Equal(t, b.slotProofs[1].proof, proof)
	f.cfg.MaxStarkProofSize = maxProofSize

	// No join starts after the deadline.
	attestations, proof, err = b.Pack(s, common.Hash{}, f.clock.Now())
	require.NoError(t, err)
	require.Len(t, attestations, 2)
	require.Equal(t, b.slotProofs[1].proof, proof)

	// Votes that are on chain earn nothing, so their slot proof is left out.
	for _, index := range f.committee {
		s.SetEpochParticipationForValidatorIndex(true, int(index), 0b111)
	}
	attestations, proof, err = b.Pack(s, common.Hash{}, deadline)
	require.NoError(t, err)
	require.Len(t, attestations, 1)
	require.Equal(t, later, attestations[0].Data)
	requireProcessStark(t, s, attestations, proof)

	for _, index := range slot2 {
		s.SetEpochParticipationForValidatorIndex(true, int(index), 0b111)
	}
	attestations, proof, err = b.Pack(s, common.Hash{}, deadline)
	require.NoError(t, err)
	require.Empty(t, attestations)
	require.Empty(t, proof)
}

func TestSlotProofIsBuiltBeforeALocalProposal(t *testing.T) {
	f := newFixture(t)
	f.addAggregate(t, f.data, f.committee, 0, 1)
	proposalSlot := f.data.Slot + f.cfg.MinAttestationInclusionDelayPQ
	proposer, ok := f.headState.ProposerIndexFromLookahead(proposalSlot)
	require.True(t, ok)

	b := f.blockProofs(t, func(index uint64) bool { return index != proposer })
	b.prepare(f.data.Slot)
	require.Empty(t, b.slotProofs)

	// Run prepares each slot from its start.
	ctx, cancel := context.WithCancel(context.Background())
	b = f.blockProofs(t, func(index uint64) bool { return index == proposer })
	b.ctx = ctx
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.Run()
	}()
	threeQuarters := f.at(f.cfg.BpsToMs(7500))
	f.clock.set(threeQuarters.Add(-time.Millisecond))
	time.Sleep(50 * time.Millisecond)
	require.Nil(t, b.slotProof(f.data.Slot))
	f.clock.set(threeQuarters)
	require.Eventually(t, func() bool { return b.slotProof(f.data.Slot) != nil }, 10*time.Second, 10*time.Millisecond)
	cancel()
	<-done
}
