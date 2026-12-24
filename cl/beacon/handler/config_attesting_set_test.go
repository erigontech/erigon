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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

func TestGetSpecAttestingSetSizes(t *testing.T) {
	for _, test := range []struct {
		name, config, core, orbit string
	}{
		{"mainnet preset", "CONFIG_NAME: custom\n", `"7168"`, `"1024"`},
		{"minimal preset", "PRESET_BASE: minimal\n", `"7168"`, `"1024"`},
		{"custom sizes", "PRESET_BASE: minimal\nCORE_SIZE: 40\nORBIT_SIZE: 16\n", `"40"`, `"16"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(test.config), 0o644))
			config, network, err := clparams.CustomConfig(path)
			require.NoError(t, err)
			spec := specData(t, &config, &network)

			require.Contains(t, spec, "CORE_SIZE")
			require.Contains(t, spec, "ORBIT_SIZE")
			require.JSONEq(t, test.core, string(spec["CORE_SIZE"]))
			require.JSONEq(t, test.orbit, string(spec["ORBIT_SIZE"]))
		})
	}
}
