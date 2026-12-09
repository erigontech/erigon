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

// The parser refuses a key it does not know, so a field cannot be introduced
// by one producer and ignored by consumers until they catch up. Room in the
// format is made now or not at all - which is what this pins.
func TestParseV2CarriesEveryFileIdentityField(t *testing.T) {
	data := `version = 2

[[blocks]]
name = "v1.0-000256-000260-headers.seg"
hash = "aa"
hash_v2 = "bb"
range = [256, 260]
root = "1111111111111111111111111111111111111111111111111111111111111111"
size = 4096
piece_length = 16384
encoding = "none"
salt = "cafe"

[blocks.da]
parity_root = "2222222222222222222222222222222222222222222222222222222222222222"
parity_size = 2048
k = 4
m = 4
field = "gf2^8"
proof_cid = "bafy-proof"
proof_hash = "cc"

[[meta]]
name = "chain-config.json"
hash = "dd"
root = "3333333333333333333333333333333333333333333333333333333333333333"
piece_length = 16384
encoding = "none"

[[caplin]]
name = "v1.0-000000-000100-beaconblocks.seg"
hash = "ee"
root = "4444444444444444444444444444444444444444444444444444444444444444"
piece_length = 32768

[[domains.accounts.files]]
name = "v2.0-accounts.0-64.kv"
range = [0, 64]
kind = "kv"
hash = "ff"
trust = "verified"
root = "5555555555555555555555555555555555555555555555555555555555555555"
piece_length = 65536
encoding = "profile-v1"
`
	m, err := ParseV2([]byte(data))
	require.NoError(t, err)

	b := m.Blocks[0]
	require.Equal(t, "bb", b.HashV2)
	require.Equal(t, uint64(16384), b.PieceLength)
	require.Equal(t, "none", b.Encoding)
	require.Equal(t, "cafe", b.Salt)
	require.NotNil(t, b.DA)
	require.Equal(t, "2222222222222222222222222222222222222222222222222222222222222222", b.DA.ParityRoot)
	require.Equal(t, uint64(2048), b.DA.ParitySize)
	require.Equal(t, uint64(4), b.DA.K)
	require.Equal(t, uint64(4), b.DA.M)
	require.Equal(t, "gf2^8", b.DA.Field)
	require.Equal(t, "bafy-proof", b.DA.ProofCID)
	require.Equal(t, "cc", b.DA.ProofHash)

	require.Equal(t, uint64(16384), m.Meta[0].PieceLength)
	require.Equal(t, "none", m.Meta[0].Encoding)
	require.Equal(t, uint64(32768), m.Caplin[0].PieceLength)
	require.Equal(t, "profile-v1", m.Domains["accounts"].Files[0].Encoding)
	require.Equal(t, uint64(65536), m.Domains["accounts"].Files[0].PieceLength)
}

func TestMarshalV2RoundTripsFileIdentity(t *testing.T) {
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{{
			Name: "a.seg",
			Hash: "aa",
			FileIdentity: FileIdentity{
				Size: 10, Root: testRoot, PieceLength: 16384, HashV2: "bb",
				Encoding: "none", Salt: "cafe",
				DA: &DABlock{ParityRoot: testParityRoot, ParitySize: 5, K: 4, M: 2, Field: "gf2^8"},
			},
		}},
	}
	raw, err := MarshalV2(m)
	require.NoError(t, err)
	got, err := ParseV2(raw)
	require.NoError(t, err)
	require.Equal(t, m.Blocks, got.Blocks)
}

func TestParseV2RefusesAFieldNoVersionDefines(t *testing.T) {
	_, err := ParseV2([]byte("version = 2\n\n[[caplin]]\nname = \"a.seg\"\nhash = \"aa\"\nnot_a_field = 1\n"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "not_a_field")
}
