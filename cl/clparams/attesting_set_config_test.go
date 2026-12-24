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

package clparams

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCustomConfigAttestingSetLimit(t *testing.T) {
	const izarAtGenesis = allForksBeforeIzarAtGenesis + "IZAR_FORK_EPOCH: 0\n"
	for _, test := range []struct {
		name     string
		config   string
		rejected bool
	}{
		{"sum at the limit", izarAtGenesis + "CORE_SIZE: 16000\nORBIT_SIZE: 384\n", false},
		{"sum above the limit", izarAtGenesis + "CORE_SIZE: 16000\nORBIT_SIZE: 385\n", true},
		{"core above the limit", izarAtGenesis + "CORE_SIZE: 16385\nORBIT_SIZE: 0\n", true},
		{"sum wraps around", izarAtGenesis + "CORE_SIZE: 2\nORBIT_SIZE: 18446744073709551615\n", true},
		{"izar scheduled later", allForksBeforeIzarAtGenesis + "IZAR_FORK_EPOCH: 5\nCORE_SIZE: 16000\nORBIT_SIZE: 385\n", true},
		{"izar unscheduled", allForksBeforeIzarAtGenesis + "CORE_SIZE: 16000\nORBIT_SIZE: 385\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadConfigString(t, test.config)
			if test.rejected {
				require.ErrorContains(t, err, "ATTESTING_SET_LIMIT")
				return
			}
			require.NoError(t, err)
		})
	}
}
