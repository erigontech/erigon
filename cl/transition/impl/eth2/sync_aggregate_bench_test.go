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
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func BenchmarkProcessSyncAggregate2420k(b *testing.B) {
	const count = 2_420_000
	cfg := &clparams.MainnetBeaconConfig
	rng := rand.New(rand.NewPCG(1, 2))
	s := state.New(cfg)
	s.SetVersion(clparams.AltairVersion)
	validators := solid.NewValidatorSet(int(cfg.ValidatorRegistryLimit))
	balances := make([]uint64, count)
	keys := make([]common.Bytes48, count)
	for i := range count {
		var key [48]byte
		for j := 0; j < 48; j += 8 {
			binary.LittleEndian.PutUint64(key[j:], rng.Uint64())
		}
		keys[i] = key
		validator := solid.NewValidator()
		validator.SetPublicKey(key)
		validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		validator.SetActivationEpoch(0)
		validator.SetExitEpoch(math.MaxUint64)
		validator.SetWithdrawableEpoch(math.MaxUint64)
		validators.Append(validator)
		balances[i] = cfg.MaxEffectiveBalance
	}
	s.SetValidators(validators)
	s.SetBalances(solid.NewUint64ListSSZFromSlice(int(cfg.ValidatorRegistryLimit), balances))

	committee := make([]common.Bytes48, cfg.SyncCommitteeSize)
	for i, position := range rng.Perm(count)[:len(committee)] {
		committee[i] = keys[position]
	}
	if err := s.SetCurrentSyncCommittee(solid.NewSyncCommitteeFromParameters(committee, keys[0])); err != nil {
		b.Fatal(err)
	}

	agg := cltypes.NewSyncAggregateWithSize(int(cfg.SyncCommitteeSize) / 8)
	for i := range agg.SyncCommiteeBits {
		if i%2 == 0 {
			agg.SyncCommiteeBits[i] = 0xff
		}
	}

	imp := &impl{}
	if err := imp.ProcessSyncAggregate(s, agg); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := imp.ProcessSyncAggregate(s, agg); err != nil {
			b.Fatal(err)
		}
	}
}
