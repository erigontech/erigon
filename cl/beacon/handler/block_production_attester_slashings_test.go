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
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := orderedForkScheduleConfig()
			cfg.AttesterSlashingsDisabledEpoch = tc.disabledEpoch
			if tc.maxCommitteesPerSlot != 0 {
				cfg.MaxCommitteesPerSlot = tc.maxCommitteesPerSlot
			}
			s := state.New(&cfg)
			s.SetVersion(tc.blockVersion)
			key, err := bls.GenerateKey()
			require.NoError(t, err)
			validator := solid.NewValidatorFromParameters(common.Bytes48(bls.CompressPublicKey(key.PublicKey())), common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
			require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
			opPool := pool.NewOperationsPool(&cfg)
			submitted := cltypes.NewAttesterSlashing(tc.submittedVersion)
			submitted.SetVersionWithConfig(tc.submittedVersion, &cfg)
			submitted.Attestation_1.AttestingIndices.Append(0)
			submitted.Attestation_2.AttestingIndices.Append(0)
			submitted.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			submitted.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
			domain, err := s.GetDomain(cfg.DomainBeaconAttester, 0)
			require.NoError(t, err)
			for _, att := range []*cltypes.IndexedAttestation{submitted.Attestation_1, submitted.Attestation_2} {
				root, err := fork.ComputeSigningRoot(att.Data, domain)
				require.NoError(t, err)
				att.Signature = common.Bytes96(key.Sign(root[:]).Bytes())
			}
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

func TestGetBlockOperationsSkipsAttesterSlashingsPastTheRegistry(t *testing.T) {
	for _, tc := range []struct {
		name               string
		indices1, indices2 []uint64
	}{
		{"first attestation", []uint64{0, 1}, []uint64{0}},
		{"second attestation", []uint64{0}, []uint64{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			validator := solid.NewValidatorFromParameters(common.Bytes48{}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
			require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
			opPool := pool.NewOperationsPool(&cfg)
			slashing := cltypes.NewAttesterSlashing(clparams.Phase0Version)
			for _, index := range tc.indices1 {
				slashing.Attestation_1.AttestingIndices.Append(index)
			}
			for _, index := range tc.indices2 {
				slashing.Attestation_2.AttestingIndices.Append(index)
			}
			slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
			opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)
			handler := &ApiHandler{beaconChainCfg: &cfg, operationsPool: opPool}

			slashings, _, _, _ := handler.getBlockOperations(s, 0)

			require.Zero(t, slashings.Len())
		})
	}
}
