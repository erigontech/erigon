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
	_ "embed"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils"
)

// The pre-state is a mainnet-preset Heze state with registered, consolidating, unregistered, slashed and
// not yet active validators, pending deposits and consolidations, and registered and unregistered builders.
// The post-state is the pyspec upgrade_to_izar of it.
var (
	//go:embed tests/izar_upgrade_pre.ssz_snappy
	izarUpgradePre []byte
	//go:embed tests/izar_upgrade_post.ssz_snappy
	izarUpgradePost []byte
)

func TestUpgradeToIzarMatchesPyspec(t *testing.T) {
	s := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(s, izarUpgradePre, int(clparams.HezeVersion)))

	require.NoError(t, s.UpgradeToIzar())

	want := New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(want, izarUpgradePost, int(clparams.IzarVersion)))
	for i := range want.ValidatorLength() {
		wantValidator, err := want.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		gotValidator, err := s.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		require.Equal(t, wantValidator, gotValidator, "validator %d", i)
	}
	got, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	wantSSZ, err := snappy.Decode(nil, izarUpgradePost)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, got)
	wantRoot, err := want.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
}
