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

package forkfrom

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func rootDID(t *testing.T) string {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.FrozenKey(crypto.CompressPubkey(&k.PublicKey))
	require.NoError(t, err)
	return scid.DIDPrefix + g.SCID
}

func TestParseValidParentTrustRoots_RecordsTheDevRootAsItsIdentity(t *testing.T) {
	dev, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	got, err := parseValidParentTrustRoots(snapshotauth.DevRootSpec)
	require.NoError(t, err)
	require.Equal(t, []string{scid.DIDPrefix + dev.SCID}, got)
}

func TestParseValidParentTrustRoots_RefusesABareKey(t *testing.T) {
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	_, err = parseValidParentTrustRoots(hex.EncodeToString(crypto.CompressPubkey(&k.PublicKey)))
	require.ErrorContains(t, err, "a trust root is an identity")
}

func TestParseValidParentTrustRoots_MultipleEntries(t *testing.T) {
	got, err := parseValidParentTrustRoots(rootDID(t) + "," + rootDID(t) + "," + rootDID(t))
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Len(t, uniq(got), 3, "distinct identities stay distinct")
}

func TestParseValidParentTrustRoots_TakesADIDSCIDDirectly(t *testing.T) {
	did := scid.DIDPrefix + "5s1UFpk7nvwX47HGTFTVuKzksHW2h41QtBZujdcEw9Bb"
	got, err := parseValidParentTrustRoots(did)
	require.NoError(t, err)
	require.Equal(t, []string{did}, got)
}

func TestParseValidParentTrustRoots_ToleratesExtraWhitespace(t *testing.T) {
	got, err := parseValidParentTrustRoots("  " + rootDID(t) + "  ,  " + rootDID(t) + "  ")
	require.NoError(t, err)
	require.Len(t, got, 2)
}

func TestParseValidParentTrustRoots_RejectsEmptyInput(t *testing.T) {
	_, err := parseValidParentTrustRoots("")
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty input")
}

func TestParseValidParentTrustRoots_RejectsMalformedInput(t *testing.T) {
	_, err := parseValidParentTrustRoots("not-an-identity")
	require.Error(t, err)
}

func TestParseValidParentTrustRoots_IgnoresEmptyComponents(t *testing.T) {
	got, err := parseValidParentTrustRoots(rootDID(t) + ",,")
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestParseValidParentTrustRoots_RejectsAllEmptyEntries(t *testing.T) {
	_, err := parseValidParentTrustRoots(",,, ,")
	require.Error(t, err)
	require.Contains(t, err.Error(), "no entries parsed")
}

func uniq(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	var out []string
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func TestParseForkRoot_RecordsOneIdentity(t *testing.T) {
	did := rootDID(t)
	got, err := parseForkRoot(did)
	require.NoError(t, err)
	require.Equal(t, did, got)
}

func TestParseForkRoot_RefusesSeveral(t *testing.T) {
	_, err := parseForkRoot(rootDID(t) + "," + rootDID(t))
	require.Error(t, err)
}

// Anyone can sign as the development root, so it cannot keep a fork private.
func TestParseForkRoot_RefusesTheDevelopmentRoot(t *testing.T) {
	_, err := parseForkRoot(snapshotauth.DevRootSpec)
	require.ErrorContains(t, err, "development")
}
