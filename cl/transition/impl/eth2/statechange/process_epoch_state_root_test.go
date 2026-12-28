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

package statechange

import (
	"errors"
	"fmt"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestProcessEpochWarmRootMatchesColdRoot(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		t.Run(version.String(), func(t *testing.T) {
			base := newRewardsTestState(t, 2048)
			upgradeTo(t, base, version)
			cfg := base.BeaconConfig()
			require.NoError(t, base.SetSlot(3*cfg.SlotsPerEpoch))
			base.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: state.PreviousEpoch(base)})
			setEffectiveBalanceCase(t, base, 0, cfg.MinActivationBalance, cfg.MinActivationBalance-2*cfg.EffectiveBalanceIncrement, common.Hash{})
			setEffectiveBalanceCase(t, base, 1, cfg.MinActivationBalance-cfg.EffectiveBalanceIncrement, cfg.MinActivationBalance+2*cfg.EffectiveBalanceIncrement, common.Hash{})
			setEffectiveBalanceCase(t, base, 2, cfg.MinActivationBalance, cfg.MinActivationBalance+2*cfg.EffectiveBalanceIncrement, common.Hash{})
			compoundingCredentials := common.Hash{}
			compoundingCredentials[0] = byte(cfg.CompoundingWithdrawalPrefix)
			setEffectiveBalanceCase(t, base, 3, cfg.MaxEffectiveBalanceElectra, cfg.MaxEffectiveBalanceElectra+2*cfg.EffectiveBalanceIncrement, compoundingCredentials)
			require.NoError(t, base.InitBeaconState())

			_, err := base.HashSSZ()
			require.NoError(t, err)

			require.NoError(t, ProcessEpoch(base))

			requireWarmRootEqualsColdRoot(t, base)
		})
	}
}

func TestEpochRegistryAndSlashingCandidates(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion} {
		for _, count := range []int{2051, 32_771} {
			t.Run(fmt.Sprintf("%s/%d", version, count), func(t *testing.T) {
				s := newRewardsTestState(t, count)
				upgradeTo(t, s, version)
				cfg := s.BeaconConfig()
				s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: state.PreviousEpoch(s)})
				for _, i := range []int{63, 64, count / 4, count - 1} {
					require.NoError(t, s.SetValidatorSlashed(i, true))
					require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(i, state.Epoch(s)+cfg.EpochsPerSlashingsVector/2))
				}
				require.NoError(t, s.SetSlashingSegmentAt(1, cfg.MinActivationBalance*1024))
				require.NoError(t, s.SetActivationEligibilityEpochForValidatorAtIndex(4, cfg.FarFutureEpoch))
				require.NoError(t, s.SetActivationEpochForValidatorAtIndex(4, cfg.FarFutureEpoch))
				require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(5, cfg.EjectionBalance))
				require.NoError(t, s.SetActivationEpochForValidatorAtIndex(6, cfg.FarFutureEpoch))
				require.NoError(t, s.InitBeaconState())
				full, err := s.Copy()
				require.NoError(t, err)
				full.SetEvents(raw.Events{OnNewValidatorActivationEpoch: func(int, uint64) error { return nil }})
				require.Nil(t, epochCandidates(full))
				require.NotNil(t, epochCandidates(s))
				require.NoError(t, ProcessEpoch(full))
				require.NoError(t, ProcessEpoch(s))
				want, err := full.HashSSZ()
				require.NoError(t, err)
				got, err := s.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, want, got)
				requireWarmRootEqualsColdRoot(t, s)
			})
		}
	}
}

func TestEpochRegistryHookChangesLaterValidator(t *testing.T) {
	s := newRewardsTestState(t, 33_011)
	upgradeTo(t, s, clparams.FuluVersion)
	cfg := s.BeaconConfig()
	require.NoError(t, s.SetActivationEligibilityEpochForValidatorAtIndex(4, cfg.FarFutureEpoch))
	require.NoError(t, s.SetActivationEpochForValidatorAtIndex(4, cfg.FarFutureEpoch))
	require.NoError(t, s.InitBeaconState())
	rejected := errors.New("reject activation")
	s.SetEvents(raw.Events{OnNewValidatorActivationEligibilityEpoch: func(i int, epoch uint64) error {
		if i == 4 {
			require.NoError(t, s.SetActivationEligibilityEpochForValidatorAtIndex(32_100, cfg.FarFutureEpoch))
			require.NoError(t, s.SetActivationEpochForValidatorAtIndex(32_100, cfg.FarFutureEpoch))
		}
		if i == 32_100 && epoch != cfg.FarFutureEpoch {
			return rejected
		}
		return nil
	}})
	require.ErrorIs(t, ProcessEpoch(s), rejected)
}
