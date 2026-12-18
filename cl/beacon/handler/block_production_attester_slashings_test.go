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
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
)

func TestGetBlockOperationsOmitsOversizedAttesterSlashings(t *testing.T) {
	for _, tc := range []struct {
		name        string
		storeEpoch  uint64
		targetEpoch uint64
		indices     int
		want        int
	}{
		{name: "Gloas block omits oversized", storeEpoch: 1, targetEpoch: 2, indices: 2, want: 0},
		{name: "Gloas block keeps one index", storeEpoch: 1, targetEpoch: 2, indices: 1, want: 1},
		{name: "pre-Gloas block keeps oversized", storeEpoch: 2, targetEpoch: 1, indices: 2, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			s := state.New(&cfg)
			s.SetVersion(clparams.ElectraVersion)
			for range 2 {
				validator := solid.NewValidatorFromParameters(common.Bytes48{}, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
				require.NoError(t, s.AddValidator(validator, cfg.MaxEffectiveBalance))
			}
			opPool := pool.NewOperationsPool(&cfg)
			slashing := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
			for i := range tc.indices {
				slashing.Attestation_1.AttestingIndices.Append(uint64(i))
				slashing.Attestation_2.AttestingIndices.Append(uint64(i))
			}
			slashing.Attestation_1.Data.BeaconBlockRoot = common.Hash{1}
			slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{2}
			opPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(slashing), slashing)
			store := mock_services.NewForkChoiceStorageMock(t)
			store.SlotVal = tc.storeEpoch * cfg.SlotsPerEpoch
			store.AttesterSlashingOversizedFn = func(s *cltypes.AttesterSlashing, slot uint64) bool {
				return slot/cfg.SlotsPerEpoch >= 2 && s.Attestation_1.AttestingIndices.Length() > 1
			}
			handler := &ApiHandler{beaconChainCfg: &cfg, operationsPool: opPool, forkchoiceStore: store}

			slashings, _, _, _ := handler.getBlockOperations(s, tc.targetEpoch*cfg.SlotsPerEpoch)

			require.Equal(t, tc.want, slashings.Len())
		})
	}
}
