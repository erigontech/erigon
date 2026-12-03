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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

const aggregateTestGenesisTime = 1_000_000

var aggregateTestNetworkConfig = &clparams.NetworkConfig{
	AttestationPropagationSlotRange: 32,
	MaximumGossipClockDisparity:     clparams.ConfigDurationMSec(500 * time.Millisecond),
}

func clockAtSlot(cfg *clparams.BeaconChainConfig, slot uint64, offset time.Duration) eth_clock.EthereumClock {
	now := time.Unix(int64(aggregateTestGenesisTime+cfg.SecondsPerSlot*slot), 0).Add(offset)
	return eth_clock.NewEthereumClockWithNow(aggregateTestGenesisTime, common.Hash{}, cfg, func() time.Time { return now })
}

// TestInGossipSlotWindow covers the slot window that the attestation and aggregate services share.
func TestInGossipSlotWindow(t *testing.T) {
	const (
		atDisparity   = 500 * time.Millisecond
		pastDisparity = 501 * time.Millisecond
	)
	farFuture := clparams.MainnetBeaconConfig.FarFutureEpoch
	for _, tc := range []struct {
		name          string
		slotsPerEpoch uint64
		denebEpoch    uint64
		slot          uint64
		nowSlot       uint64
		nowOffset     time.Duration
		inWindow      bool
	}{
		{name: "capella range end at disparity", denebEpoch: farFuture, slot: 288, nowSlot: 321, nowOffset: atDisparity, inWindow: true},
		{name: "capella range end past disparity", denebEpoch: farFuture, slot: 288, nowSlot: 321, nowOffset: pastDisparity},
		{name: "capella previous epoch beyond range", denebEpoch: farFuture, slot: 288, nowSlot: 351},
		{name: "future slot at disparity", slot: 288, nowSlot: 288, nowOffset: -atDisparity, inWindow: true},
		{name: "future slot past disparity", slot: 288, nowSlot: 288, nowOffset: -pastDisparity},
		{name: "max slot", slot: math.MaxUint64, nowSlot: 352},
		{name: "deneb previous epoch beyond range", slot: 288, nowSlot: 351, inWindow: true},
		{name: "deneb two epochs old at disparity", slot: 319, nowSlot: 352, nowOffset: atDisparity, inWindow: true},
		{name: "deneb two epochs old past disparity", slot: 319, nowSlot: 352, nowOffset: pastDisparity},
		{name: "deneb previous slot after the disparity of its end", slot: 351, nowSlot: 352, nowOffset: 600 * time.Millisecond, inWindow: true},
		{name: "first deneb epoch accepts previous capella epoch", denebEpoch: 10, slot: 288, nowSlot: 340, inWindow: true},
		{name: "8-slot epoch two epochs old within range", slotsPerEpoch: 8, slot: 8, nowSlot: 31},
		{name: "8-slot epoch previous epoch", slotsPerEpoch: 8, slot: 8, nowSlot: 23, inWindow: true},
		{name: "before genesis at disparity", slot: 0, nowOffset: -atDisparity, inWindow: true},
		{name: "before genesis past disparity", slot: 0, nowOffset: -pastDisparity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			if tc.slotsPerEpoch != 0 {
				cfg.SlotsPerEpoch = tc.slotsPerEpoch
			}
			cfg.AltairForkEpoch = 0
			cfg.BellatrixForkEpoch = 0
			cfg.CapellaForkEpoch = 0
			cfg.DenebForkEpoch = tc.denebEpoch
			cfg.ElectraForkEpoch = farFuture
			cfg.FuluForkEpoch = farFuture
			cfg.GloasForkEpoch = farFuture

			require.Equal(t, tc.inWindow, inGossipSlotWindow(&cfg, aggregateTestNetworkConfig, clockAtSlot(&cfg, tc.nowSlot, tc.nowOffset), tc.slot))
		})
	}
}
