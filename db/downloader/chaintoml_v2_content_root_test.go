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

package downloader

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A residency claim keys on (name, root), so the root has to survive the
// manifest in every section a file can appear in.
func TestParseV2CarriesContentRootInEverySection(t *testing.T) {
	data := `version = 2

[[blocks]]
name = "v1.0-000256-000260-headers.seg"
hash = "aa"
range = [256, 260]
root = "1111111111111111111111111111111111111111111111111111111111111111"
size = 4096

[[caplin]]
name = "v1.0-000000-000100-beaconblocks.seg"
hash = "bb"
root = "2222222222222222222222222222222222222222222222222222222222222222"
size = 8192

[[domains.accounts.files]]
name = "v2.0-accounts.0-64.kv"
range = [0, 64]
kind = "kv"
hash = "cc"
trust = "verified"
root = "3333333333333333333333333333333333333333333333333333333333333333"
size = 16384
`
	m, err := ParseV2([]byte(data))
	require.NoError(t, err)

	require.Len(t, m.Blocks, 1)
	require.Equal(t, "1111111111111111111111111111111111111111111111111111111111111111", m.Blocks[0].Root)
	require.Equal(t, uint64(4096), m.Blocks[0].Size)

	require.Len(t, m.Caplin, 1)
	require.Equal(t, "2222222222222222222222222222222222222222222222222222222222222222", m.Caplin[0].Root)
	require.Equal(t, uint64(8192), m.Caplin[0].Size)

	dm := m.Domains["accounts"]
	require.NotNil(t, dm)
	require.Len(t, dm.Files, 1)
	require.Equal(t, "3333333333333333333333333333333333333333333333333333333333333333", dm.Files[0].Root)
	require.Equal(t, uint64(16384), dm.Files[0].Size)
}
