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
	return cfg
}

func TestGetBlockOperationsOmitsAttesterSlashingsFromGloas(t *testing.T) {
	for _, tc := range []struct {
		name         string
		targetEpoch  uint64
		blockVersion clparams.StateVersion
		want         int
	}{
		{name: "Gloas block omits the slashing", targetEpoch: 3, blockVersion: clparams.GloasVersion, want: 0},
		{name: "pre-Gloas block keeps the slashing", targetEpoch: 2, blockVersion: clparams.FuluVersion, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := orderedForkScheduleConfig()
			require.Equal(t, tc.blockVersion, cfg.GetCurrentStateVersion(tc.targetEpoch))
			s := state.New(&cfg)
			s.SetVersion(tc.blockVersion)
			validator := solid.NewValidatorFromParameters(common.Bytes48{}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
			require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
			opPool := pool.NewOperationsPool(&cfg)
			slashing := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
			slashing.Attestation_1.AttestingIndices.Append(0)
			slashing.Attestation_2.AttestingIndices.Append(0)
			slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
			opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)
			handler := &ApiHandler{beaconChainCfg: &cfg, operationsPool: opPool}

			slashings, _, _, _ := handler.getBlockOperations(s, tc.targetEpoch*cfg.SlotsPerEpoch)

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
			require.Equal(t, decodedRoot, producedRoot)
			require.Equal(t, tc.want, decoded.AttesterSlashings.Len())
		})
	}
}
