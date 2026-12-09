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

// Withholding has to reach every section an entry can live in, or a name
// dropped from one is still offered from another.
func TestChainTomlV2Withhold(t *testing.T) {
	t.Parallel()

	m := &ChainTomlV2{
		Blocks: []BlockFileEntry{
			{Name: "v1.1-004110-004120-transactions.seg", Hash: "b1"},
			{Name: "v1.1-004120-004130-transactions.seg", Hash: "b2"},
		},
		Caplin: []CaplinFileEntry{
			{Name: "v1.0-000000-000100-beaconblocks.seg", Hash: "c1"},
		},
		Meta: []PlainFileEntry{{Name: "erigondb.toml", Hash: "m1"}},
		Salt: []PlainFileEntry{{Name: "salt-blocks.txt", Hash: "s1"}},
		Domains: map[string]*DomainManifest{
			"accounts": {Files: []DomainFileEntry{
				{Name: "domain/v2.0-accounts.256-384.kv", Hash: "d1"},
				{Name: "domain/v2.0-accounts.384-388.kv", Hash: "d2"},
			}},
		},
	}

	withheld := m.Withhold(map[string]struct{}{
		"v1.1-004110-004120-transactions.seg": {},
		"domain/v2.0-accounts.256-384.kv":     {},
		"salt-blocks.txt":                     {},
		"not-present.kv":                      {},
	})

	require.ElementsMatch(t, []string{
		"v1.1-004110-004120-transactions.seg",
		"domain/v2.0-accounts.256-384.kv",
		"salt-blocks.txt",
	}, withheld)

	names := map[string]bool{}
	for _, it := range ChainTomlV2ToItems(m) {
		names[it.Name] = true
	}
	require.False(t, names["v1.1-004110-004120-transactions.seg"])
	require.False(t, names["domain/v2.0-accounts.256-384.kv"])
	require.False(t, names["salt-blocks.txt"])
	require.True(t, names["v1.1-004120-004130-transactions.seg"], "a deliverable sibling must stay")
	require.True(t, names["domain/v2.0-accounts.384-388.kv"])
	require.True(t, names["v1.0-000000-000100-beaconblocks.seg"])
	require.True(t, names["erigondb.toml"])

	require.Empty(t, m.Withhold(nil), "withholding nothing changes nothing")
}
