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

// meta and salt were name-to-hash maps, which left them the only sections
// unable to carry a root. As entry lists they take the same fields as the
// rest.
func TestParseV2ReadsMetaAndSaltAsEntryLists(t *testing.T) {
	data := `version = 2

[[meta]]
name = "chain-config.json"
hash = "aa"
root = "1111111111111111111111111111111111111111111111111111111111111111"
size = 64

[[salt]]
name = "salt-blocks.txt"
hash = "bb"
root = "2222222222222222222222222222222222222222222222222222222222222222"
size = 4
trust = "verified"
`
	m, err := ParseV2([]byte(data))
	require.NoError(t, err)

	require.Len(t, m.Meta, 1)
	require.Equal(t, "chain-config.json", m.Meta[0].Name)
	require.Equal(t, "aa", m.Meta[0].Hash)
	require.Equal(t, "1111111111111111111111111111111111111111111111111111111111111111", m.Meta[0].Root)
	require.Equal(t, uint64(64), m.Meta[0].Size)

	require.Len(t, m.Salt, 1)
	require.Equal(t, "salt-blocks.txt", m.Salt[0].Name)
	require.Equal(t, "verified", m.Salt[0].Trust)
	require.Equal(t, uint64(4), m.Salt[0].Size)
}

// The old shape refuses as a pile of unknown keys, which reads as a rogue
// producer rather than a peer on the earlier format. The report has to say
// which it is.
func TestParseV2RefusesTheOldMetaMapShape(t *testing.T) {
	_, err := ParseV2([]byte("version = 2\n\n[meta]\n\"chain-config.json\" = \"aa\"\n[salt]\n\"salt-state.txt\" = \"bb\"\n"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "meta/salt as tables")
	require.Contains(t, err.Error(), "chain-config.json")
}

// Flattening to items is what the canonical view and the download planner
// read, so both sections have to reach it.
func TestChainTomlV2ToItemsIncludesMetaAndSalt(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Meta:    []PlainFileEntry{{Name: "chain-config.json", Hash: "aa"}},
		Salt:    []PlainFileEntry{{Name: "salt-blocks.txt", Hash: "bb"}},
	}
	names := map[string]string{}
	for _, it := range ChainTomlV2ToItems(m) {
		names[it.Name] = it.Hash
	}
	require.Equal(t, map[string]string{"chain-config.json": "aa", "salt-blocks.txt": "bb"}, names)
}
