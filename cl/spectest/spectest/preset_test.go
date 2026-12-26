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
	"math"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

func TestMinimalPresetReplacesMainnetConfig(t *testing.T) {
	if os.Getenv("ERIGON_SPECTEST_CHILD") == t.Name() {
		cfg := clparams.MainnetBeaconConfig
		require.Equal(t, "minimal", cfg.ConfigName)
		require.Equal(t, uint64(8), cfg.SlotsPerEpoch)
		require.Equal(t, uint64(32), cfg.ChurnLimitQuotient)
		require.Equal(t, uint64(411392), cfg.FuluForkEpoch)
		require.Equal(t, uint64(math.MaxUint64), cfg.GloasForkEpoch)
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "ERIGON_SPECTEST_CHILD="+t.Name(), "ERIGON_CL_SPECTEST_PRESET=minimal")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
}

func TestUnknownPresetFails(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "ERIGON_CL_SPECTEST_PRESET=minimall")
	output, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(output), `unknown ERIGON_CL_SPECTEST_PRESET "minimall"`)
}
