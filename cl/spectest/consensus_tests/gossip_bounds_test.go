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

package consensus_tests

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func TestGossipCurrentSlotRejectsInvalidTimeConfig(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	beaconState := state.New(&config)
	beaconState.SetGenesisTime(^uint64(0))
	_, ok := gossipCurrentSlot(beaconState, 0)
	require.False(t, ok)

	config.SecondsPerSlot = 0
	beaconState = state.New(&config)
	_, ok = gossipCurrentSlot(beaconState, 0)
	require.False(t, ok)
}

func TestAttesterSlashingDisabledWithClockDisparity(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	config.AttesterSlashingsDisabledEpoch = 1
	beaconState := state.New(&config)
	require.NoError(t, beaconState.SetSlot(31))
	// Both attestations have the same data, so a slashing that passes the epoch guard is rejected.
	slashing := cltypes.NewAttesterSlashing(clparams.FuluVersion)
	slashing.Attestation_1.Data = &solid.AttestationData{}
	slashing.Attestation_2.Data = &solid.AttestationData{}

	require.Equal(t, "reject", validateAttesterSlashing(beaconState, slashing, 383_499, nil))
	require.Equal(t, "ignore", validateAttesterSlashing(beaconState, slashing, 383_500, nil))
}

func TestGossipSyncSubcommitteePublicKeysRejectsInvalidBounds(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	config.SyncCommitteeSubnetCount = 0
	_, ok := gossipSyncSubcommitteePublicKeys(&config, state.New(&config).CurrentSyncCommittee(), 0)
	require.False(t, ok)

	config = clparams.MainnetBeaconConfig
	_, ok = gossipSyncSubcommitteePublicKeys(&config, state.New(&config).CurrentSyncCommittee(), config.SyncCommitteeSubnetCount)
	require.False(t, ok)
}

func TestGossipBitsSuperset(t *testing.T) {
	require.True(t, gossipBitsSuperset([]byte{0b1110}, []byte{0b0110}))
	require.True(t, gossipBitsSuperset([]byte{0b0110}, []byte{0b0110}))
	require.False(t, gossipBitsSuperset([]byte{0b0010}, []byte{0b0110}))
	require.False(t, gossipBitsSuperset([]byte{0b0110}, []byte{0b0110, 0}))
}
