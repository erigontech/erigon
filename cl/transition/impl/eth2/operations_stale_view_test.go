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

package eth2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func electraStateWith(t testing.TB, cfg *clparams.BeaconChainConfig, vals ...solid.Validator) *state.CachingBeaconState {
	t.Helper()
	s := state.New(cfg)
	s.SetVersion(clparams.ElectraVersion)
	for _, v := range vals {
		require.NoError(t, s.AddValidator(v, 40_000_000_000))
		s.AddPreviousEpochParticipationFlags(0)
		s.AddCurrentEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}
	require.NoError(t, s.SetSlot(cfg.SlotsPerEpoch*(cfg.ShardCommitteePeriod+10)))
	require.NoError(t, s.InitBeaconState())
	return s
}

func eth1Credentials(cfg *clparams.BeaconChainConfig, addr byte) common.Hash {
	var wc common.Hash
	wc[0] = byte(cfg.ETH1AddressWithdrawalPrefixByte)
	wc[12] = addr
	return wc
}
