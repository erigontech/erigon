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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

// TestInGossipSlotWindow covers the slot window that the attestation and aggregate services share.
func TestInGossipSlotWindow(t *testing.T) {
	const genesisTime = 1_000_000
	const (
		atDisparity   = 500 * time.Millisecond
		pastDisparity = 501 * time.Millisecond
	)
	netCfg := &clparams.NetworkConfig{AttestationPropagationSlotRange: 32, MaximumGossipClockDisparity: clparams.ConfigDurationMSec(atDisparity)}
	farFuture := clparams.MainnetBeaconConfig.FarFutureEpoch
	for _, tc := range []struct {
		name          string
		slotsPerEpoch uint64
		denebEpoch    uint64
		electra       bool
		slot          uint64
		nowSlot       uint64
		nowOffset     time.Duration
		inWindow      bool
	}{
		{name: "capella within range", denebEpoch: farFuture, slot: 288, nowSlot: 320, inWindow: true},
		{name: "capella range end at disparity", denebEpoch: farFuture, slot: 288, nowSlot: 321, nowOffset: atDisparity, inWindow: true},
		{name: "capella range end past disparity", denebEpoch: farFuture, slot: 288, nowSlot: 321, nowOffset: pastDisparity},
		{name: "capella previous epoch beyond range", denebEpoch: farFuture, slot: 288, nowSlot: 351},
		{name: "capella future slot", denebEpoch: farFuture, slot: 288, nowSlot: 287},
		{name: "capella future slot at disparity", denebEpoch: farFuture, slot: 288, nowSlot: 288, nowOffset: -atDisparity, inWindow: true},
		{name: "capella future slot past disparity", denebEpoch: farFuture, slot: 288, nowSlot: 288, nowOffset: -pastDisparity},
		{name: "capella max slot", denebEpoch: farFuture, slot: math.MaxUint64, nowSlot: 320},
		{name: "deneb previous epoch beyond range", slot: 288, nowSlot: 351, inWindow: true},
		{name: "deneb current epoch", slot: 320, nowSlot: 351, inWindow: true},
		{name: "deneb two epochs old at disparity", slot: 319, nowSlot: 352, nowOffset: atDisparity, inWindow: true},
		{name: "deneb two epochs old past disparity", slot: 319, nowSlot: 352, nowOffset: pastDisparity},
		{name: "deneb future slot at disparity", slot: 288, nowSlot: 288, nowOffset: -atDisparity, inWindow: true},
		{name: "deneb future slot past disparity", slot: 288, nowSlot: 288, nowOffset: -pastDisparity},
		{name: "deneb future slot in the current epoch", slot: 300, nowSlot: 290},
		{name: "deneb max slot", slot: math.MaxUint64, nowSlot: 352},
		{name: "an hour before genesis", slot: 0, nowOffset: -time.Hour},
		{name: "before genesis at disparity", slot: 0, nowOffset: -atDisparity, inWindow: true},
		{name: "before genesis past disparity", slot: 0, nowOffset: -pastDisparity},
		{name: "first deneb epoch accepts previous capella epoch", denebEpoch: 10, slot: 288, nowSlot: 340, inWindow: true},
		{name: "electra previous epoch beyond range", electra: true, slot: 288, nowSlot: 351, inWindow: true},
		{name: "electra two epochs old past disparity", electra: true, slot: 319, nowSlot: 352, nowOffset: pastDisparity},
		{name: "16-slot epoch two epochs old at disparity", slotsPerEpoch: 16, slot: 143, nowSlot: 160, nowOffset: atDisparity, inWindow: true},
		{name: "16-slot epoch two epochs old past disparity", slotsPerEpoch: 16, slot: 143, nowSlot: 160, nowOffset: pastDisparity},
		{name: "8-slot epoch previous epoch", slotsPerEpoch: 8, slot: 8, nowSlot: 23, inWindow: true},
		{name: "8-slot epoch two epochs old within range", slotsPerEpoch: 8, slot: 8, nowSlot: 31},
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
			if tc.electra {
				cfg.ElectraForkEpoch = 0
			}
			cfg.FuluForkEpoch = farFuture
			cfg.GloasForkEpoch = farFuture
			now := time.Unix(int64(genesisTime+cfg.SecondsPerSlot*tc.nowSlot), 0).Add(tc.nowOffset)
			clock := eth_clock.NewEthereumClockWithNow(genesisTime, common.Hash{}, &cfg, func() time.Time { return now })

			require.Equal(t, tc.inWindow, inGossipSlotWindow(&cfg, netCfg, clock, tc.slot, clock.GetCurrentSlot()))
		})
	}
}
