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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func TestRemovePQRegistrationMissKeepsList(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: 1})
	s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{1}})
	validators := s.GetValidatorPQRegistrations()
	builders := s.GetBuilderPQRegistrations()

	RemoveValidatorPQRegistration(s, 2)
	RemoveBuilderPQRegistration(s, common.Bytes48{2})
	require.Same(t, validators, s.GetValidatorPQRegistrations())
	require.Same(t, builders, s.GetBuilderPQRegistrations())

	RemoveValidatorPQRegistration(s, 1)
	RemoveBuilderPQRegistration(s, common.Bytes48{1})
	require.Zero(t, s.GetValidatorPQRegistrations().Len())
	require.Zero(t, s.GetBuilderPQRegistrations().Len())
}

func TestRemovePQRegistrationKeepsOrderAndLeavesCopiesUntouched(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.HezeVersion)
	for i := uint64(1); i <= 4; i++ {
		s.GetValidatorPQRegistrations().Append(&solid.ValidatorPQRegistration{ValidatorIndex: i})
		s.GetBuilderPQRegistrations().Append(&solid.BuilderPQRegistration{BuilderPubkey: common.Bytes48{byte(i)}})
	}
	copied, err := s.Copy()
	require.NoError(t, err)
	rootBefore, err := copied.HashSSZ()
	require.NoError(t, err)

	RemoveValidatorPQRegistration(s, 2)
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
	require.Equal(t, []uint64{1, 3, 4}, validators)
	require.Equal(t, []common.Bytes48{{1}, {3}, {4}}, builders)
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
		{"validator", func(s *CachingBeaconState) { RemoveValidatorPQRegistration(s, 2) }},
		{"builder", func(s *CachingBeaconState) { RemoveBuilderPQRegistration(s, common.Bytes48{2}) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := &clparams.MainnetBeaconConfig
			s := New(cfg)
			s.SetVersion(clparams.HezeVersion)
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
