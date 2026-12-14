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
	"github.com/erigontech/erigon/common"
)

func TestRemovePQRegistrationMissKeepsList(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	addValidators(s, 10)
	s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{1}})
	validators := s.GetValidatorPQRegistrations()
	builders := s.GetBuilderPQRegistrations()

	s.RemoveValidatorPQRegistration(2)
	RemoveBuilderPQRegistration(s, common.Bytes48{2})
	require.Same(t, validators, s.GetValidatorPQRegistrations())
	require.Same(t, builders, s.GetBuilderPQRegistrations())

	s.RemoveValidatorPQRegistration(1)
	RemoveBuilderPQRegistration(s, common.Bytes48{1})
	require.Zero(t, s.GetValidatorPQRegistrations().Len())
	require.Zero(t, s.GetBuilderPQRegistrations().Len())
}

func TestRemovePQRegistrationSwapsInTheLastEntryAndLeavesCopiesUntouched(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	addValidators(s, 10)
	for i := uint64(1); i <= 4; i++ {
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i})
		s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{byte(i)}})
	}
	copied, err := s.Copy()
	require.NoError(t, err)
	rootBefore, err := copied.HashSSZ()
	require.NoError(t, err)

	s.RemoveValidatorPQRegistration(2)
	RemoveBuilderPQRegistration(s, common.Bytes48{2})

	var validators []uint64
	s.GetValidatorPQRegistrations().Range(func(_ int, r *solid.ValidatorPQRegistration, _ int) bool {
		validators = append(validators, r.ValidatorIndex)
		return true
	})
	var builders []common.Bytes48
	s.GetBuilderPQRegistrations().Range(func(_ int, r *solid.BuilderPQRegistration, _ int) bool {
		builders = append(builders, r.BuilderPubkey)
		return true
	})
	require.Equal(t, []uint64{1, 4, 3}, validators)
	require.Equal(t, []common.Bytes48{{1}, {4}, {3}}, builders)
	require.Equal(t, 4, copied.GetValidatorPQRegistrations().Len())
	require.Equal(t, 4, copied.GetBuilderPQRegistrations().Len())
	require.Equal(t, uint64(2), copied.GetValidatorPQRegistrations().Get(1).ValidatorIndex)
	rootAfter, err := copied.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, rootBefore, rootAfter)
	removedRoot, err := s.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, rootBefore, removedRoot)
}

func TestRemovePQRegistrationAfterHashingMatchesDecodedState(t *testing.T) {
	for _, test := range []struct {
		name   string
		remove func(*CachingBeaconState)
	}{
		{"validator", func(s *CachingBeaconState) { s.RemoveValidatorPQRegistration(2) }},
		{"builder", func(s *CachingBeaconState) { RemoveBuilderPQRegistration(s, common.Bytes48{2}) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			s := New(cfg)
			s.SetVersion(clparams.HezeVersion)
			addValidators(s, 10)
			for i := uint64(1); i <= 4; i++ {
				s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i})
				s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{byte(i)}})
			}
			rootBefore, err := s.HashSSZ()
			require.NoError(t, err)

			test.remove(s)

			rootAfter, err := s.HashSSZ()
			require.NoError(t, err)
			require.NotEqual(t, rootBefore, rootAfter)
			encoded, err := s.EncodeSSZ(nil)
			require.NoError(t, err)
			decoded := New(cfg)
			require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.HezeVersion)))
			decodedRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, decodedRoot, rootAfter)
		})
	}
}

func TestRemoveLastPQRegistrationKeepsTheOrderOfTheRest(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	addValidators(s, 10)
	for i := uint64(1); i <= 4; i++ {
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i})
		s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{byte(i)}})
	}

	s.RemoveValidatorPQRegistration(4)
	RemoveBuilderPQRegistration(s, common.Bytes48{4})

	require.Equal(t, []uint64{1, 2, 3}, validatorPQIndices(s))
	require.Equal(t, []common.Bytes48{{1}, {2}, {3}}, builderPQPubkeys(s))
}

func validatorPQIndices(s *CachingBeaconState) []uint64 {
	var out []uint64
	s.GetValidatorPQRegistrations().Range(func(_ int, r *solid.ValidatorPQRegistration, _ int) bool {
		out = append(out, r.ValidatorIndex)
		return true
	})
	return out
}

func builderPQPubkeys(s *CachingBeaconState) []common.Bytes48 {
	var out []common.Bytes48
	s.GetBuilderPQRegistrations().Range(func(_ int, r *solid.BuilderPQRegistration, _ int) bool {
		out = append(out, r.BuilderPubkey)
		return true
	})
	return out
}

// specRemove is the spec's remove_validator_pq_registration on a plain slice.
func specRemove(registrations []solid.ValidatorPQRegistration, validatorIndex uint64) []solid.ValidatorPQRegistration {
	for i, r := range registrations {
		if r.ValidatorIndex == validatorIndex {
			registrations[i] = registrations[len(registrations)-1]
			return registrations[:len(registrations)-1]
		}
	}
	return registrations
}

type pqModel struct {
	state *CachingBeaconState
	spec  []solid.ValidatorPQRegistration
}

func TestRemoveValidatorPQRegistrationMatchesSpecAcrossCopies(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for seed := range int64(50) {
		rng := rand.New(rand.NewSource(seed))
		root := New(cfg)
		root.SetVersion(clparams.HezeVersion)
		addValidators(root, 24)
		models := []*pqModel{{state: root, spec: []solid.ValidatorPQRegistration{}}}
		const validators = 24
		for step := range 300 {
			m := models[rng.Intn(len(models))]
			index := uint64(rng.Intn(validators))
			switch op := rng.Intn(14); {
			case op < 3:
				registration := solid.ValidatorPQRegistration{ValidatorIndex: index, PQData: [72]byte{byte(step)}}
				position := slices.IndexFunc(m.spec, func(r solid.ValidatorPQRegistration) bool { return r.ValidatorIndex == index })
				registrations := m.state.GetValidatorPQRegistrations()
				if position >= 0 {
					m.spec[position] = registration
					registrations.Set(position, &registration)
				} else {
					m.spec = append(m.spec, registration)
					registrations.Append(&registration)
				}
				if rng.Intn(2) == 0 {
					m.state.SetValidatorPQRegistrations(registrations)
				}
			case op < 7:
				m.spec = specRemove(m.spec, index)
				m.state.RemoveValidatorPQRegistration(index)
			case op < 9:
				cpy, err := m.state.Copy()
				require.NoError(t, err)
				models = append(models, &pqModel{state: cpy, spec: slices.Clone(m.spec)})
			case op < 10:
				_, err := m.state.HashSSZ()
				require.NoError(t, err)
			default:
				m.state.RemoveValidatorPQRegistration(validators)
			}
			for _, model := range models {
				require.Equal(t, model.spec, validatorPQRegistrationsOf(model.state), "seed %d step %d", seed, step)
			}
		}
		for _, model := range models {
			want := New(cfg)
			want.SetVersion(clparams.HezeVersion)
			for _, r := range model.spec {
				want.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: r.ValidatorIndex, PQData: r.PQData})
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

func hezeStateWithPQRegistrations(indices ...uint64) *CachingBeaconState {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	addValidators(s, 100)
	for _, index := range indices {
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: index})
	}
	return s
}

func addValidators(s *CachingBeaconState, n int) {
	for range n {
		if err := s.AddValidator(solid.NewValidator(), 0); err != nil {
			panic(err)
		}
	}
}

func indicesOf(s *CachingBeaconState) []uint64 {
	out := []uint64{}
	for _, r := range validatorPQRegistrationsOf(s) {
		out = append(out, r.ValidatorIndex)
	}
	return out
}

func TestRemoveValidatorPQRegistrationRemovesFirstDuplicate(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 2, 1)
	registrations := s.GetValidatorPQRegistrations()
	registrations.Get(0).PQData[0] = 0xa
	registrations.Get(2).PQData[0] = 0xb
	s.RemoveValidatorPQRegistration(1)
	got := validatorPQRegistrationsOf(s)
	require.Len(t, got, 2)
	require.Equal(t, uint64(1), got[0].ValidatorIndex)
	require.Equal(t, byte(0xb), got[0].PQData[0])
	require.Equal(t, uint64(2), got[1].ValidatorIndex)
	s.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{2}, indicesOf(s))
}

func TestRemoveValidatorPQRegistrationAfterSetRegistrations(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 2, 3)
	s.RemoveValidatorPQRegistration(99)
	s.SetValidatorPQRegistrations(hezeStateWithPQRegistrations(3, 2, 1).GetValidatorPQRegistrations())
	s.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{3, 2}, indicesOf(s))
}

func TestRemoveValidatorPQRegistrationAfterCopyIntoReusedState(t *testing.T) {
	dst := hezeStateWithPQRegistrations(1, 2, 3)
	dst.RemoveValidatorPQRegistration(99)
	src := hezeStateWithPQRegistrations(3, 2, 1)
	require.NoError(t, src.CopyInto(dst))
	dst.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{3, 2}, indicesOf(dst))
}

func TestRemoveValidatorPQRegistrationAfterDecodeIntoReusedState(t *testing.T) {
	dst := hezeStateWithPQRegistrations(1, 2, 3)
	dst.RemoveValidatorPQRegistration(99)
	encoded, err := hezeStateWithPQRegistrations(3, 2, 1).EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, dst.DecodeSSZ(encoded, int(clparams.HezeVersion)))
	dst.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{3, 2}, indicesOf(dst))
}

func TestRemoveValidatorPQRegistrationIndexAfterSecondRemoval(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 2, 3, 4, 2)
	s.RemoveValidatorPQRegistration(99)
	s.RemoveValidatorPQRegistration(98)
	s.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{2, 2, 3, 4}, indicesOf(s))
	s.RemoveValidatorPQRegistration(4)
	require.Equal(t, []uint64{2, 2, 3}, indicesOf(s))
	s.RemoveValidatorPQRegistration(3)
	require.Equal(t, []uint64{2, 2}, indicesOf(s))
}

func TestRemoveValidatorPQRegistrationIgnoresRegistrationOutsideRegistry(t *testing.T) {
	const outside = uint64(1) << 40
	s := hezeStateWithPQRegistrations(1, outside, 2, 3)
	s.RemoveValidatorPQRegistration(2)
	require.Equal(t, []uint64{1, outside, 3}, indicesOf(s))
	s.RemoveValidatorPQRegistration(outside)
	require.Equal(t, []uint64{1, outside, 3}, indicesOf(s))
	s.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{3, outside}, indicesOf(s))
	s.RemoveValidatorPQRegistration(3)
	require.Equal(t, []uint64{outside}, indicesOf(s))

	moved := hezeStateWithPQRegistrations(1, 2, outside)
	moved.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{outside, 2}, indicesOf(moved))
	moved.RemoveValidatorPQRegistration(2)
	require.Equal(t, []uint64{outside}, indicesOf(moved))
}

func TestRemoveValidatorPQRegistrationAfterRegistryGrowsToCoverIt(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 100, 2)
	require.Equal(t, 100, s.ValidatorLength())
	s.RemoveValidatorPQRegistration(1)
	addValidators(s, 1)
	s.RemoveValidatorPQRegistration(100)
	require.Equal(t, []uint64{2}, indicesOf(s))
}

func TestRemoveValidatorPQRegistrationIndexRemovesLastTwice(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 2, 3)
	s.RemoveValidatorPQRegistration(3)
	s.RemoveValidatorPQRegistration(3)
	require.Equal(t, []uint64{1, 2}, indicesOf(s))
}

func TestRemoveValidatorPQRegistrationIndexNotSharedWithCopy(t *testing.T) {
	src := hezeStateWithPQRegistrations(1, 2, 3)
	src.RemoveValidatorPQRegistration(98)
	dst, err := src.Copy()
	require.NoError(t, err)
	dst.RemoveValidatorPQRegistration(2)
	src.RemoveValidatorPQRegistration(2)
	require.Equal(t, []uint64{1, 3}, indicesOf(dst))
	require.Equal(t, []uint64{1, 3}, indicesOf(src))
}

func TestRemoveValidatorPQRegistrationIndexSwapFixUp(t *testing.T) {
	s := hezeStateWithPQRegistrations(1, 2, 3, 4)
	s.RemoveValidatorPQRegistration(1)
	require.Equal(t, []uint64{4, 2, 3}, indicesOf(s))
	s.RemoveValidatorPQRegistration(4)
	require.Equal(t, []uint64{3, 2}, indicesOf(s))
}
