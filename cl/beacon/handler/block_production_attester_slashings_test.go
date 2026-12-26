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

package handler

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
)

func orderedForkScheduleConfig() clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 1
	cfg.FuluForkEpoch = 2
	cfg.GloasForkEpoch = 3
	cfg.HezeForkEpoch = 4
	cfg.IzarForkEpoch = 5
	return cfg
}

func TestGetBlockOperationsAttesterSlashingsFork(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		submittedVersion     clparams.StateVersion
		blockVersion         clparams.StateVersion
		epoch                uint64
		maxCommitteesPerSlot uint64
		disabledEpoch        uint64
		want                 int
	}{
		{"Deneb into Electra", clparams.DenebVersion, clparams.ElectraVersion, 1, 0, 3, 1},
		{"Deneb into Fulu", clparams.DenebVersion, clparams.FuluVersion, 2, 0, 3, 1},
		{"Deneb into Electra with configured limits", clparams.DenebVersion, clparams.ElectraVersion, 1, 4, 3, 1},
		{"Deneb into Fulu with configured limits", clparams.DenebVersion, clparams.FuluVersion, 2, 4, 3, 1},
		{"Electra into Fulu the epoch before disabling", clparams.ElectraVersion, clparams.FuluVersion, 2, 0, 3, 1},
		{"Electra into Fulu from the disabled epoch", clparams.ElectraVersion, clparams.FuluVersion, 2, 0, 2, 0},
		{"Electra into Gloas before the disabled epoch", clparams.ElectraVersion, clparams.GloasVersion, 3, 0, 4, 0},
		{"Electra into Gloas from the disabled epoch", clparams.ElectraVersion, clparams.GloasVersion, 3, 0, 3, 0},
		{"Electra into Heze before the disabled epoch", clparams.ElectraVersion, clparams.HezeVersion, 4, 0, 5, 0},
		{"Electra into Izar", clparams.ElectraVersion, clparams.IzarVersion, 5, 0, 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := orderedForkScheduleConfig()
			cfg.AttesterSlashingsDisabledEpoch = tc.disabledEpoch
			if tc.maxCommitteesPerSlot != 0 {
				cfg.MaxCommitteesPerSlot = tc.maxCommitteesPerSlot
			}
			s := state.New(&cfg)
			s.SetVersion(tc.blockVersion)
			validator := solid.NewValidatorFromParameters(common.Bytes48{}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
			if tc.blockVersion >= clparams.IzarVersion {
				validator = solid.NewValidatorPQ()
				validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
				validator.SetExitEpoch(cfg.FarFutureEpoch)
				validator.SetWithdrawableEpoch(cfg.FarFutureEpoch)
			}
			require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
			opPool := pool.NewOperationsPool(&cfg)
			submitted := cltypes.NewAttesterSlashing(tc.submittedVersion)
			submitted.SetVersionWithConfig(tc.submittedVersion, &cfg)
			submitted.Attestation_1.AttestingIndices.Append(0)
			submitted.Attestation_2.AttestingIndices.Append(0)
			submitted.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			submitted.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
			originalCap := submitted.Attestation_1.AttestingIndices.Cap()
			originalRoot, err := submitted.HashSSZ()
			require.NoError(t, err)
			opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(submitted), submitted)
			handler := &ApiHandler{beaconChainCfg: &cfg, operationsPool: opPool}

			slashings, _, _, _ := handler.getBlockOperations(s, tc.epoch*cfg.SlotsPerEpoch)
			require.Equal(t, tc.want, slashings.Len())
			body := cltypes.NewBeaconBody(&cfg, tc.blockVersion)
			body.AttesterSlashings = slashings
			encoded, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			producedRoot, err := body.HashSSZ()
			require.NoError(t, err)
			decoded := cltypes.NewBeaconBody(&cfg, tc.blockVersion)
			require.NoError(t, decoded.DecodeSSZ(encoded, int(tc.blockVersion)))
			decodedRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, decodedRoot, producedRoot, "produced body root must match decoding at the block fork")
			require.Equal(t, tc.want, decoded.AttesterSlashings.Len())
			if tc.want == 0 {
				return
			}
			expectedSlashingRoot, err := decoded.AttesterSlashings.Get(0).HashSSZ()
			require.NoError(t, err)
			actualSlashingRoot, err := slashings.Get(0).HashSSZ()
			require.NoError(t, err)
			require.Equal(t, expectedSlashingRoot, actualSlashingRoot)
			expectedCap := int(cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlot)
			require.Equal(t, expectedCap, slashings.Get(0).Attestation_1.AttestingIndices.Cap())
			require.Equal(t, expectedCap, slashings.Get(0).Attestation_2.AttestingIndices.Cap())

			require.Equal(t, originalCap, submitted.Attestation_1.AttestingIndices.Cap())
			require.Equal(t, originalCap, submitted.Attestation_2.AttestingIndices.Cap())
			pooledRoot, err := submitted.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, originalRoot, pooledRoot)
			slashings.Get(0).Attestation_1.AttestingIndices.Set(0, 1)
			require.Zero(t, submitted.Attestation_1.AttestingIndices.Get(0))
		})
	}
}

func TestGetBlockOperationsIncludesAttesterSlashingsInIzarBlocks(t *testing.T) {
	for name, disabledEpoch := range map[string]uint64{"disabled from genesis": 0, "never disabled": math.MaxUint64} {
		t.Run(name, func(t *testing.T) {
			cfg := pqConfig()
			cfg.AttesterSlashingsDisabledEpoch = disabledEpoch
			s, _ := izarPackingStateWithConfig(t, cfg, 1, 0)
			slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
			slashing.SetVersionWithConfig(clparams.IzarVersion, cfg)
			for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
				att.AttestingIndices.Append(0)
				att.XMSSSignatures.Append(new(solid.XMSSSignature))
			}
			opPool := pool.NewOperationsPool(cfg)
			opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)
			handler := &ApiHandler{beaconChainCfg: cfg, operationsPool: opPool}

			slashings, _, _, _ := handler.getBlockOperations(s, s.Slot())
			require.Equal(t, 1, slashings.Len())
		})
	}
}
