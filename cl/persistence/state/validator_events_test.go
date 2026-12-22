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

package state_accessors

import (
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestStateEventsPQValidator(t *testing.T) {
	validator := solid.NewValidatorPQ()
	validator.SetPublicKey([48]byte{8: 1, 47: 2})
	validator.SetVrfRoot(common.Bytes40{3})
	validator.SetExitEpoch(7)
	events := NewStateEvents()
	events.AddValidator(4, validator.View())
	events.ChangeExitEpoch(4, 9)
	events.ChangeMaxEffectiveBalance(4, 64_000_000_000)

	var added []solid.Validator
	var exitEpochs, maxEffectiveBalances []uint64
	require.NoError(t, ReplayEvents(func(_ uint64, v solid.ValidatorView) error {
		added = append(added, v.Clone())
		return nil
	}, func(_, exitEpoch uint64) error {
		exitEpochs = append(exitEpochs, exitEpoch)
		return nil
	}, nil, nil, nil, nil, nil, func(index, maxEffectiveBalance uint64) error {
		require.Equal(t, uint64(4), index)
		maxEffectiveBalances = append(maxEffectiveBalances, maxEffectiveBalance)
		return nil
	}, events))
	require.Equal(t, []solid.Validator{validator}, added)
	require.Equal(t, []uint64{9}, exitEpochs)
	require.Equal(t, []uint64{64_000_000_000}, maxEffectiveBalances)
}

func TestStateEvents(t *testing.T) {
	events := NewStateEvents()
	events.AddValidator(0, solid.NewValidator().View())
	events.ChangeExitEpoch(1, 3)
	events.ChangeWithdrawableEpoch(1, 4)
	events.ChangeWithdrawalCredentials(1, [32]byte{2})
	events.ChangeActivationEpoch(1, 5)
	events.ChangeActivationEligibilityEpoch(1, 6)
	events.ChangeSlashed(1, true)
	// Make one for index 2
	events.AddValidator(2, solid.NewValidator().View())
	events.ChangeExitEpoch(2, 2)
	events.ChangeWithdrawableEpoch(2, 3)
	events.ChangeWithdrawalCredentials(2, [32]byte{1})
	events.ChangeActivationEpoch(2, 4)
	events.ChangeActivationEligibilityEpoch(2, 5)
	events.ChangeSlashed(2, true)
	// Ok now lets replay it.
	require.NoError(t, ReplayEvents(func(validatorIndex uint64, validator solid.ValidatorView) error {
		require.Equal(t, validator, solid.NewValidator().View())
		return nil
	}, func(validatorIndex, exitEpoch uint64) error {
		if validatorIndex == 1 {
			require.Equal(t, uint64(3), exitEpoch)
		} else {
			require.Equal(t, uint64(2), exitEpoch)
		}
		return nil
	}, func(validatorIndex, withdrawableEpoch uint64) error {
		if validatorIndex == 1 {
			require.Equal(t, uint64(4), withdrawableEpoch)
		} else {
			require.Equal(t, uint64(3), withdrawableEpoch)
		}
		return nil
	}, func(validatorIndex uint64, withdrawalCredentials common.Hash) error {
		if validatorIndex == 1 {
			require.Equal(t, withdrawalCredentials, common.Hash([32]byte{2}))
		} else {
			require.Equal(t, withdrawalCredentials, common.Hash([32]byte{1}))
		}
		return nil
	}, func(validatorIndex, activationEpoch uint64) error {
		if validatorIndex == 1 {
			require.Equal(t, uint64(5), activationEpoch)
		} else {
			require.Equal(t, uint64(4), activationEpoch)
		}
		return nil
	}, func(validatorIndex, activationEligibilityEpoch uint64) error {
		if validatorIndex == 1 {
			require.Equal(t, uint64(6), activationEligibilityEpoch)
		} else {
			require.Equal(t, uint64(5), activationEligibilityEpoch)
		}
		return nil
	}, func(validatorIndex uint64, slashed bool) error {
		require.True(t, slashed)
		return nil
	}, nil, events))
}
