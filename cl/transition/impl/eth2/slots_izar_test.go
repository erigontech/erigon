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

package eth2_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

func TestProcessSlotsUpgradesToIzarAtForkEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 3
	s := state.New(&cfg)
	s.SetVersion(clparams.HezeVersion)
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range uint64(64) {
		var credentials common.Hash
		credentials[0] = byte(cfg.ETH1AddressWithdrawalPrefixByte)
		credentials[31] = byte(i)
		validator := solid.NewValidatorFromParameters(common.Bytes48{0xa0, byte(i)}, credentials, cfg.MinActivationBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(validator, cfg.MinActivationBalance))
		var pqData common.Bytes80
		pqData[0], pqData[1] = 0x10, byte(i)
		registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: i, PQData: pqData, TargetIndex: i, SweepThreshold: 64})
	}
	s.SetValidatorPQRegistrations(registrations)
	s.SetCurrentEpochParticipation(solid.NewParticipationBitList(s.ValidatorLength(), int(cfg.ValidatorRegistryLimit)))
	s.SetPreviousEpochParticipation(solid.NewParticipationBitList(s.ValidatorLength(), int(cfg.ValidatorRegistryLimit)))
	s.SetInactivityScores(make([]uint64, s.ValidatorLength()))
	forkSlot := cfg.IzarForkEpoch * cfg.SlotsPerEpoch
	require.NoError(t, s.SetSlot(forkSlot-1))

	require.NoError(t, transition.DefaultMachine.ProcessSlots(s, forkSlot))

	require.Equal(t, clparams.IzarVersion, s.Version())
	require.Equal(t, common.Bytes4(utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))), s.Fork().CurrentVersion)
	validator, err := s.ValidatorForValidatorIndex(5)
	require.NoError(t, err)
	require.Equal(t, common.Bytes40{0x10, 5}, validator.XMSSPublicKey())
	require.Equal(t, 64*cfg.EffectiveBalanceIncrement, validator.MaxEffectiveBalance())
	index, ok := s.ValidatorIndexByPubkey(state.PadXMSSPubkey(common.Bytes40{0x10, 5}))
	require.True(t, ok)
	require.Equal(t, uint64(5), index)
	require.Equal(t, int(cfg.PtcSizeIzar), s.GetPtcWindow().Get(int(2*cfg.SlotsPerEpoch)).Length())
}
