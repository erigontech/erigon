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

package pool

import (
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func pqData(slot, slotsPerEpoch uint64, root byte) *solid.AttestationData {
	epoch := slot / slotsPerEpoch
	return &solid.AttestationData{
		Slot:            slot,
		BeaconBlockRoot: common.Hash{root},
		Target:          solid.Checkpoint{Epoch: epoch, Root: common.Hash{0xee, byte(epoch)}},
	}
}

// pqAggregate builds a one-committee aggregate; bits are attesters in committee order, such as "1100".
func pqAggregate(data *solid.AttestationData, committee int, bits string) *solid.Attestation {
	aggregationBits := solid.NewBitList(0, 1<<17)
	for _, b := range bits {
		aggregationBits.Append(byte(b - '0'))
	}
	committeeBits := solid.NewBitVector(16)
	if err := committeeBits.SetBitAt(committee, true); err != nil {
		panic(err)
	}
	return &solid.Attestation{AggregationBits: aggregationBits, Data: data, CommitteeBits: committeeBits}
}

func TestPQAttestationPoolSingles(t *testing.T) {
	p := NewPQAttestationPool()
	data := pqData(33, 32, 1)
	single := func(data *solid.AttestationData, committee, attester uint64, sig byte) *solid.SingleAttestation {
		return &solid.SingleAttestation{CommitteeIndex: committee, AttesterIndex: attester, Data: data, XMSSSignature: []byte{sig}}
	}
	first := single(data, 2, 7, 1)
	require.True(t, p.AddSingle(first))
	// A validator signs one attestation per target epoch, so a second one for the same epoch is not kept.
	require.False(t, p.AddSingle(single(pqData(34, 32, 2), 2, 7, 2)))
	other := single(data, 2, 8, 3)
	require.True(t, p.AddSingle(other))
	require.True(t, p.AddSingle(single(data, 3, 9, 4)))
	require.True(t, p.AddSingle(single(pqData(34, 32, 1), 2, 10, 5)))

	require.ElementsMatch(t, []*solid.SingleAttestation{first, other}, p.SingleAttestations(33, 2))
	require.Empty(t, p.SingleAttestations(33, 0))
}

// The cases of the spec should_broadcast_aggregate table: an aggregate of attesters 0 and 1 in a committee of four.
// A covered aggregate gets the kept aggregate that covers it.
func TestPQAttestationPoolCovered(t *testing.T) {
	data := pqData(33, 32, 1)
	for _, tc := range []struct {
		name     string
		received []*solid.Attestation
		covered  bool
	}{
		{name: "nothing"},
		{name: "subset", received: []*solid.Attestation{pqAggregate(data, 0, "1000")}},
		{name: "strict superset", received: []*solid.Attestation{pqAggregate(data, 0, "1110")}, covered: true},
		{name: "identical", received: []*solid.Attestation{pqAggregate(data, 0, "1100")}, covered: true},
		{name: "union is not compared", received: []*solid.Attestation{pqAggregate(data, 0, "1000"), pqAggregate(data, 0, "0100")}},
		{name: "disjoint", received: []*solid.Attestation{pqAggregate(data, 0, "0011")}},
		{name: "other committee", received: []*solid.Attestation{pqAggregate(data, 1, "1111")}},
		{name: "other data", received: []*solid.Attestation{pqAggregate(pqData(33, 32, 2), 0, "1111")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewPQAttestationPool()
			for _, att := range tc.received {
				added, err := p.AddAggregate(PQAggregate{Attestation: att, Proof: []byte{1}})
				require.NoError(t, err)
				require.True(t, added)
			}
			covering, err := p.Covering(pqAggregate(data, 0, "1100"))
			require.NoError(t, err)
			if !tc.covered {
				require.Nil(t, covering)
				return
			}
			require.Equal(t, &PQAggregate{Attestation: tc.received[0], Proof: []byte{1}}, covering)
		})
	}
}

// A proof cannot be split or joined, so an aggregate is kept unless another one covers it, and it replaces those it covers.
func TestPQAttestationPoolAggregates(t *testing.T) {
	p := NewPQAttestationPool()
	data := pqData(33, 32, 1)
	add := func(att *solid.Attestation, proof byte) bool {
		added, err := p.AddAggregate(PQAggregate{Attestation: att, Proof: []byte{proof}})
		require.NoError(t, err)
		return added
	}
	require.True(t, add(pqAggregate(data, 0, "1000"), 1))
	require.True(t, add(pqAggregate(data, 0, "0100"), 2))
	require.False(t, add(pqAggregate(data, 0, "1000"), 3))
	superset := pqAggregate(data, 0, "1110")
	require.True(t, add(superset, 4))
	otherCommittee := pqAggregate(data, 1, "1000")
	require.True(t, add(otherCommittee, 5))
	require.ElementsMatch(t, []PQAggregate{
		{Attestation: superset, Proof: []byte{4}},
		{Attestation: otherCommittee, Proof: []byte{5}},
	}, p.Aggregates())

	_, err := p.AddAggregate(PQAggregate{Attestation: pqAggregate(data, 0, "1000")})
	require.NoError(t, err)
	twoCommittees := pqAggregate(data, 0, "1000")
	require.NoError(t, twoCommittees.CommitteeBits.SetBitAt(1, true))
	_, err = p.AddAggregate(PQAggregate{Attestation: twoCommittees})
	require.Error(t, err)
}

// Only the target epochs of the newest attestation and the one before it can still go into a block.
func TestPQAttestationPoolPrunesOldEpochs(t *testing.T) {
	p := NewPQAttestationPool()
	old := pqData(5*32, 32, 1)
	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: old}))
	added, err := p.AddAggregate(PQAggregate{Attestation: pqAggregate(old, 0, "1")})
	require.NoError(t, err)
	require.True(t, added)

	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: pqData(6*32, 32, 1)}))
	require.Len(t, p.SingleAttestations(5*32, 0), 1)

	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: pqData(7*32, 32, 1)}))
	require.Empty(t, p.SingleAttestations(5*32, 0))
	require.Empty(t, p.Aggregates())
	require.False(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 2, Data: old}))
	added, err = p.AddAggregate(PQAggregate{Attestation: pqAggregate(old, 0, "1")})
	require.NoError(t, err)
	require.False(t, added)
}
