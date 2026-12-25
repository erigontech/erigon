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

package state

import (
	_ "embed"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
)

// The pre-state is a mainnet-preset Heze state with registered, consolidating, unregistered, slashed and
// not yet active validators, pending deposits and consolidations, and registered and unregistered builders.
// The post-state is the pyspec upgrade_to_izar of it.
var (
	//go:embed tests/izar_upgrade_pre.ssz_snappy
	izarUpgradePre []byte
	//go:embed tests/izar_upgrade_post.ssz_snappy
	izarUpgradePost []byte
)

func TestUpgradeToIzarMatchesPyspec(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))

	require.NoError(t, s.UpgradeToIzar())

	want := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(want, izarUpgradePost, int(clparams.IzarVersion)))
	for i := range want.ValidatorLength() {
		wantValidator, err := want.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		gotValidator, err := s.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		require.Equal(t, wantValidator, gotValidator, "validator %d", i)
	}
	got, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	wantSSZ, err := snappy.Decode(nil, izarUpgradePost)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, got)
	wantRoot, err := want.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
}

func TestUpgradeToIzarKeepsLockedBalanceOfLegacySource(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))
	const source, target, eth = 3, 9, uint64(1_000_000_000)
	s.AppendPendingConsolidation(&solid.PendingConsolidation{SourceIndex: source, TargetIndex: target})
	s.GetPendingPartialWithdrawals().Append(&solid.PendingPartialWithdrawal{ValidatorIndex: source, Amount: 15 * eth})
	s.SetPendingPartialWithdrawals(s.GetPendingPartialWithdrawals())
	require.NoError(t, s.SetValidatorBalance(source, 40*eth))

	require.NoError(t, s.UpgradeToIzar())

	sourceBalance, err := s.ValidatorBalance(source)
	require.NoError(t, err)
	require.Equal(t, 15*eth, sourceBalance)
	targetBalance, err := s.ValidatorBalance(target)
	require.NoError(t, err)
	require.Equal(t, uint64(2_045_000_000_017), targetBalance)
	require.Equal(t, 1, s.GetPendingPartialWithdrawals().Len())
	require.Equal(t, uint64(target), s.GetPendingPartialWithdrawals().Get(0).ValidatorIndex)
}

func TestUpgradeToIzarKeepsEpochsOfWithdrawableLegacyValidator(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))
	const legacy = 3
	epoch := Epoch(s)
	require.NoError(t, s.SetExitEpochForValidatorAtIndex(legacy, epoch-2))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(legacy, epoch-1))

	require.NoError(t, s.UpgradeToIzar())

	validator, err := s.ValidatorForValidatorIndex(legacy)
	require.NoError(t, err)
	require.False(t, validator.Slashed())
	require.Equal(t, epoch-2, validator.ExitEpoch())
	require.Equal(t, epoch-1, validator.WithdrawableEpoch())
}
