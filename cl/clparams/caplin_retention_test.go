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

func TestCaplinRetentionLegacyFlags(t *testing.T) {
	beaconCfg := MainnetBeaconConfig
	for _, test := range []struct {
		name      string
		retention CaplinRetention
		want      []string
	}{
		{name: "blocks", retention: CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor()}, want: []string{"--caplin.blocks-archive"}},
		{name: "archive", retention: CaplinRetention{Mode: CaplinPruneModeArchive}, want: []string{"--caplin.blobs-archive", "--caplin.states-archive"}},
		{name: "fixed blobs", retention: CaplinRetention{Mode: CaplinPruneModePruned, Blocks: CaplinAllFloor(), Sidecars: CaplinSlotFloor(14_000_000)}, want: []string{"--caplin.blocks-archive", "--caplin.blobs-archive-from-slot=14000000"}},
		{name: "none", retention: CaplinRetention{Mode: CaplinPruneModeSpec}, want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, exact, err := LegacyRetentionFlags(test.retention, &beaconCfg)
			require.NoError(t, err)
			require.True(t, exact)
			require.Equal(t, test.want, got)
		})
	}
}
