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

	require.Len(t, p.Singles(), 4)
	require.Contains(t, p.Singles(), first)
	require.Contains(t, p.Singles(), other)
}

// Only the target epochs of the newest attestation and the one before it can still go into a block.
func TestPQAttestationPoolPrunesOldEpochs(t *testing.T) {
	p := NewPQAttestationPool()
	old := pqData(5*32, 32, 1)
	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: old}))

	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: pqData(6*32, 32, 1)}))
	require.Len(t, p.Singles(), 2)

	require.True(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 1, Data: pqData(7*32, 32, 1)}))
	for _, single := range p.Singles() {
		require.NotEqual(t, old, single.Data)
	}
	require.False(t, p.AddSingle(&solid.SingleAttestation{AttesterIndex: 2, Data: old}))
}
