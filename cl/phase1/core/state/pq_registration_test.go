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
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

type pqModel struct {
	state *CachingBeaconState
	want  []solid.ValidatorPQRegistration
}

func TestValidatorPQRegistrationsStayIsolatedAcrossCopies(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	const validators = 24
	for seed := range int64(50) {
		rng := rand.New(rand.NewSource(seed))
		root := New(cfg)
		root.SetVersion(clparams.HezeVersion)
		models := []*pqModel{{state: root, want: []solid.ValidatorPQRegistration{}}}
		for step := range 300 {
			m := models[rng.Intn(len(models))]
			switch op := rng.Intn(10); {
			case op < 6:
				index := uint64(rng.Intn(validators))
				registration := solid.ValidatorPQRegistration{ValidatorIndex: index, PQData: [80]byte{byte(step)}}
				position := slices.IndexFunc(m.want, func(r solid.ValidatorPQRegistration) bool { return r.ValidatorIndex == index })
				registrations := m.state.GetValidatorPQRegistrations()
				if position >= 0 {
					m.want[position] = registration
					registrations.Set(position, &registration)
				} else {
					m.want = append(m.want, registration)
					registrations.Append(&registration)
				}
				m.state.SetValidatorPQRegistrations(registrations)
			case op < 8 && len(models) < 8:
				cpy, err := m.state.Copy()
				require.NoError(t, err)
				models = append(models, &pqModel{state: cpy, want: slices.Clone(m.want)})
			default:
				_, err := m.state.HashSSZ()
				require.NoError(t, err)
			}
			for _, model := range models {
				if got := validatorPQRegistrationsOf(model.state); !slices.Equal(model.want, got) {
					require.Equal(t, model.want, got, "seed %d step %d", seed, step)
				}
			}
		}
		for _, model := range models {
			want := New(cfg)
			want.SetVersion(clparams.HezeVersion)
			for _, r := range model.want {
				want.GetValidatorPQRegistrations().Append(&r)
			}
			wantRoot, err := want.GetValidatorPQRegistrations().HashSSZ()
			require.NoError(t, err)
			gotRoot, err := model.state.GetValidatorPQRegistrations().HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot, "seed %d", seed)
		}
	}
}

func validatorPQRegistrationsOf(s *CachingBeaconState) []solid.ValidatorPQRegistration {
	out := []solid.ValidatorPQRegistration{}
	s.GetValidatorPQRegistrations().Range(func(_ int, r *solid.ValidatorPQRegistration, _ int) bool {
		out = append(out, *r)
		return true
	})
	return out
}
