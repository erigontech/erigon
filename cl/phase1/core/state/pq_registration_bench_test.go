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
	"fmt"
	"math/rand"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func BenchmarkRemoveValidatorPQRegistrationMassExit(b *testing.B) {
	const (
		registered = 1_000_000
		exits      = 131_072
	)
	base := New(&clparams.MainnetBeaconConfig)
	base.SetVersion(clparams.HezeVersion)
	addValidators(base, registered)
	for i := range registered {
		base.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)})
	}
	rng := rand.New(rand.NewSource(1))
	exiting := make([]uint64, 0, exits)
	for _, i := range rng.Perm(registered)[:exits/2] {
		exiting = append(exiting, uint64(i))
	}
	for i := range exits / 2 {
		exiting = append(exiting, uint64(registered+i))
	}
	rng.Shuffle(len(exiting), func(i, j int) { exiting[i], exiting[j] = exiting[j], exiting[i] })

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		b.StopTimer()
		s, err := base.Copy()
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		for _, validatorIndex := range exiting {
			s.RemoveValidatorPQRegistration(validatorIndex)
		}
	}
}

func BenchmarkRemoveValidatorPQRegistrationFewExits(b *testing.B) {
	const registered = 1_000_000
	base := New(&clparams.MainnetBeaconConfig)
	base.SetVersion(clparams.HezeVersion)
	addValidators(base, registered)
	for i := range registered {
		base.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)})
	}
	for _, exits := range []int{1, 2} {
		b.Run(fmt.Sprintf("exits=%d", exits), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				s, err := base.Copy()
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				for i := range exits {
					s.RemoveValidatorPQRegistration(uint64(registered/2 + i))
				}
			}
		})
	}
}

func BenchmarkRemoveValidatorPQRegistrationFewRegistrations(b *testing.B) {
	const validators = 1_000_000
	for _, registered := range []int{0, 1000} {
		base := New(&clparams.MainnetBeaconConfig)
		base.SetVersion(clparams.HezeVersion)
		addValidators(base, validators)
		for i := range registered {
			base.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)})
		}
		for _, exits := range []int{1, 2, 16} {
			b.Run(fmt.Sprintf("registered=%d/exits=%d", registered, exits), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					s, err := base.Copy()
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					for i := range exits {
						s.RemoveValidatorPQRegistration(uint64(validators/2 + i))
					}
				}
			})
		}
	}
}
