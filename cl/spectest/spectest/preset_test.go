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

package spectest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

func TestUsePreset(t *testing.T) {
	savedConfig, savedPreset := clparams.MainnetBeaconConfig, Preset
	t.Cleanup(func() { clparams.MainnetBeaconConfig, Preset = savedConfig, savedPreset })

	require.EqualError(t, UsePreset("minimall"), `unknown preset "minimall"`)
	require.Equal(t, savedPreset, Preset)

	require.NoError(t, UsePreset("minimal"))
	require.Equal(t, "minimal", Preset)
	cfg := clparams.MainnetBeaconConfig
	require.Equal(t, "minimal", cfg.ConfigName)
	require.Equal(t, uint64(8), cfg.SlotsPerEpoch)
	require.Equal(t, uint64(32), cfg.ChurnLimitQuotient)
	require.Equal(t, savedConfig.FuluForkEpoch, cfg.FuluForkEpoch)
	require.Equal(t, savedConfig.GloasForkEpoch, cfg.GloasForkEpoch)
}
