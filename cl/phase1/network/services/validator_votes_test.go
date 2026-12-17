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

	"github.com/erigontech/erigon/cl/clparams"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// Every validator votes once per epoch, so a node that receives all subnets sees about a thirty-second of the
// validator set per slot; the record must hold all of them for the whole epoch.
func TestValidatorVotesKeepsEveryVoterOfAnEpoch(t *testing.T) {
	votes := newValidatorVotes(2)
	for index := range uint64(1_200_000) {
		require.True(t, votes.claim(index, 10))
	}

	require.True(t, votes.seen(0, 10))
	require.False(t, votes.claim(0, 10))
}

// Gossip accepts votes of the previous and the current epoch, so a validator can have one vote in each.
func TestValidatorVotesKeepsPreviousAndCurrentEpochApart(t *testing.T) {
	votes := newValidatorVotes(2)

	require.True(t, votes.claim(7, 9))
	require.True(t, votes.claim(7, 10))
	require.False(t, votes.claim(7, 9))
	require.False(t, votes.claim(7, 10))
	require.False(t, votes.seen(8, 10))
}

func TestValidatorVotesDropsEpochsBeforeThePreviousOne(t *testing.T) {
	votes := newValidatorVotes(2)
	require.True(t, votes.claim(7, 8))
	require.True(t, votes.claim(7, 9))

	require.True(t, votes.claim(1, 10))

	require.False(t, votes.seen(7, 8))
	require.True(t, votes.seen(7, 9))
	require.Len(t, votes.byEpoch, 2)
}

// The gossip window spans three epochs on mainnet, and more when an epoch is shorter than the range.
func TestValidatorVoteEpochsCoverThePropagationRange(t *testing.T) {
	require.Equal(t, uint64(3), validatorVoteEpochs(&clparams.MainnetBeaconConfig, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
	minimal := clparams.MainnetBeaconConfig
	minimal.SlotsPerEpoch = 8
	require.Equal(t, uint64(6), validatorVoteEpochs(&minimal, &clparams.NetworkConfig{AttestationPropagationSlotRange: 32}))
	require.Equal(t, uint64(3), validatorVoteEpochs(&minimal, &clparams.NetworkConfig{AttestationPropagationSlotRange: 9}))
}

func TestAttestationServiceSizesTheVoteWindowFromItsConfigs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	netCfg, beaconCfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	service := NewAttestationService(ctx, nil, nil, nil, nil, nil, beaconCfg, netCfg, nil, nil, false).(*attestationService)

	require.Equal(t, uint64(3), service.validatorVotes.epochs)
}

func TestValidatorVotesKeepTheOldestEpochOfTheWindow(t *testing.T) {
	votes := newValidatorVotes(5)
	require.True(t, votes.claim(7, 6))

	require.True(t, votes.claim(1, 10))
	require.True(t, votes.seen(7, 6))
	require.False(t, votes.claim(7, 6))
	require.True(t, votes.claim(8, 6))

	require.True(t, votes.claim(1, 11))
	require.False(t, votes.seen(7, 6))
}

// A vote verified before the window moved on can be claimed afterwards; no copy of it may count as new.
func TestValidatorVotesRefuseVotesOlderThanTheWindow(t *testing.T) {
	votes := newValidatorVotes(2)
	require.True(t, votes.claim(1, 10))

	require.False(t, votes.claim(7, 8))
	require.False(t, votes.claim(7, 8))
}

// Within MAXIMUM_GOSSIP_CLOCK_DISPARITY of an epoch boundary the gossip window admits votes for three target epochs at
// once. A vote for the oldest of them must still be new after a vote for the newest one.
func TestValidatorVotesKeepEveryEpochTheGossipWindowAdmits(t *testing.T) {
	const disparity = 400 * time.Millisecond
	farFuture := clparams.MainnetBeaconConfig.FarFutureEpoch
	for _, tc := range []struct {
		name       string
		denebEpoch uint64
		slotRange  uint64
		oldSlot    uint64
		newSlot    uint64
		nowSlot    uint64
		nowOffset  time.Duration
	}{
		{name: "deneb past disparity", oldSlot: 319, newSlot: 352, nowSlot: 352, nowOffset: disparity},
		{name: "deneb future disparity", oldSlot: 288, newSlot: 352, nowSlot: 352, nowOffset: -disparity},
		{name: "deneb range shorter than an epoch", slotRange: 31, oldSlot: 319, newSlot: 352, nowSlot: 352, nowOffset: -disparity},
		{name: "capella past disparity", denebEpoch: farFuture, oldSlot: 319, newSlot: 352, nowSlot: 352, nowOffset: disparity},
		{name: "capella future disparity", denebEpoch: farFuture, oldSlot: 319, newSlot: 352, nowSlot: 352, nowOffset: -disparity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.AltairForkEpoch = 0
			cfg.BellatrixForkEpoch = 0
			cfg.CapellaForkEpoch = 0
			cfg.DenebForkEpoch = tc.denebEpoch
			cfg.ElectraForkEpoch = farFuture
			cfg.FuluForkEpoch = farFuture
			cfg.GloasForkEpoch = farFuture
			clock := clockAtSlot(&cfg, tc.nowSlot, tc.nowOffset)
			netCfg := *aggregateTestNetworkConfig
			if tc.slotRange != 0 {
				netCfg.AttestationPropagationSlotRange = tc.slotRange
			}
			require.True(t, inGossipSlotWindow(&cfg, &netCfg, clock, tc.oldSlot))
			require.True(t, inGossipSlotWindow(&cfg, &netCfg, clock, tc.newSlot))
			oldEpoch, newEpoch := tc.oldSlot/cfg.SlotsPerEpoch, tc.newSlot/cfg.SlotsPerEpoch
			require.Equal(t, oldEpoch+2, newEpoch)

			votes := newValidatorVotes(validatorVoteEpochs(&cfg, &netCfg))
			require.True(t, votes.claim(1, newEpoch))
			require.True(t, votes.claim(2, oldEpoch))
		})
	}
}
