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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func BenchmarkValidatorPQRegistrationBatch(b *testing.B) {
	const existing, batch = 1_000_000, 1024
	cfg := clparams.MainnetBeaconConfig
	far := cfg.FarFutureEpoch
	vals := make([]solid.Validator, batch)
	requests := newPQRequests(&cfg)
	for i := range vals {
		var pubkey [48]byte
		binary.LittleEndian.PutUint32(pubkey[:], uint32(i))
		vals[i] = solid.NewValidatorFromParameters(pubkey, compoundingCredentials(&cfg, 0xaa), 32_000_000_000, false, 0, 0, far, far)
		req := &solid.ValidatorPQRegistrationRequest{ValidatorPubkey: pubkey}
		req.SourceAddress[0] = 0xaa
		binary.LittleEndian.PutUint32(req.PQData[:], uint32(existing+i))
		requests.ValidatorPQRegistrations.Append(req)
	}
	base := hezeStateWith(b, &cfg, vals...)
	registrations := base.GetValidatorPQRegistrations()
	for i := range existing {
		registration := &solid.ValidatorPQRegistration{ValidatorIndex: uint64(batch + i)}
		binary.LittleEndian.PutUint32(registration.PQData[:], uint32(i))
		registrations.Append(registration)
	}
	base.SetValidatorPQRegistrations(registrations)

	run := func(b *testing.B, apply func(*state.CachingBeaconState) error) {
		for b.Loop() {
			b.StopTimer()
			s, err := base.Copy()
			require.NoError(b, err)
			b.StartTimer()
			require.NoError(b, apply(s))
		}
	}
	b.Run("one by one", func(b *testing.B) {
		run(b, func(s *state.CachingBeaconState) error {
			return solid.RangeErr[*solid.ValidatorPQRegistrationRequest](requests.ValidatorPQRegistrations, func(_ int, req *solid.ValidatorPQRegistrationRequest, _ int) error {
				return (&impl{}).ProcessValidatorPQRegistrationRequest(s, req)
			})
		})
	})
	b.Run("batch", func(b *testing.B) {
		run(b, func(s *state.CachingBeaconState) error {
			return processValidatorPQRegistrations(s, requests.ValidatorPQRegistrations)
		})
	})
}
