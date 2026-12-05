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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/cidstore"
)

// A reference to a sidecar carries both halves: the CID names the content and
// is the integrity check, the info-hash is only how to join the swarm. The
// info-hash is a SHA-1 digest, so leaving it as the integrity check is what
// made its weakness an authenticity question rather than a routing one.
func TestChainTomlV2_CarriesACIDBesideEachSidecarInfoHash(t *testing.T) {
	bundle := []byte("a proof bundle")
	logBytes := []byte("an identity log")
	bundleCID, err := cidstore.CIDOf(bundle)
	require.NoError(t, err)
	logCID, err := cidstore.CIDOf(logBytes)
	require.NoError(t, err)

	in := &ChainTomlV2{
		Version:           ChainTomlV2Version,
		AuthorityUCANHash: "aabbccddeeff00112233445566778899aabbccdd",
		AuthorityUCANCID:  bundleCID.String(),
		IdentityLogHash:   "00112233445566778899aabbccddeeff00112233",
		IdentityLogCID:    logCID.String(),
	}
	raw, err := MarshalV2(in)
	require.NoError(t, err)

	out, err := ParseV2(raw)
	require.NoError(t, err)
	assert.Equal(t, in.AuthorityUCANHash, out.AuthorityUCANHash)
	assert.Equal(t, in.AuthorityUCANCID, out.AuthorityUCANCID)
	assert.Equal(t, in.IdentityLogHash, out.IdentityLogHash)
	assert.Equal(t, in.IdentityLogCID, out.IdentityLogCID)
}

// A manifest from a publisher that predates the CID still parses, and says
// nothing about content rather than naming the wrong thing.
func TestChainTomlV2_ACIDlessManifestStillParses(t *testing.T) {
	in := &ChainTomlV2{
		Version:           ChainTomlV2Version,
		AuthorityUCANHash: "aabbccddeeff00112233445566778899aabbccdd",
	}
	raw, err := MarshalV2(in)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "cid")

	out, err := ParseV2(raw)
	require.NoError(t, err)
	assert.Empty(t, out.AuthorityUCANCID)
	assert.Empty(t, out.IdentityLogCID)
}
