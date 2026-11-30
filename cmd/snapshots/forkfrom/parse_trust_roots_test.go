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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func keyHex(t *testing.T) string {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return hex.EncodeToString(crypto.CompressPubkey(&k.PublicKey))
}

// Whatever an operator writes, what is recorded is the identity.
func TestParseValidParentTrustRoots_RecordsIdentities(t *testing.T) {
	got, err := parseValidParentTrustRoots(keyHex(t))
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.True(t, strings.HasPrefix(got[0], scid.DIDPrefix), got[0])
	_, ok := scid.ParseDID(got[0])
	require.True(t, ok)
}

func TestParseValidParentTrustRoots_OneKeyIsOneIdentityHoweverSpelled(t *testing.T) {
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	pub := crypto.CompressPubkey(&k.PublicKey)

	viaHex, err := parseValidParentTrustRoots(hex.EncodeToString(pub))
	require.NoError(t, err)
	viaPrefixed, err := parseValidParentTrustRoots("0x" + hex.EncodeToString(pub))
	require.NoError(t, err)

	require.Equal(t, viaHex, viaPrefixed)
}

func TestParseValidParentTrustRoots_MultipleEntries(t *testing.T) {
	got, err := parseValidParentTrustRoots(keyHex(t) + "," + keyHex(t) + "," + keyHex(t))
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Len(t, uniq(got), 3, "distinct keys are distinct identities")
}

func TestParseValidParentTrustRoots_TakesADIDSCIDDirectly(t *testing.T) {
	did := scid.DIDPrefix + "5s1UFpk7nvwX47HGTFTVuKzksHW2h41QtBZujdcEw9Bb"
	got, err := parseValidParentTrustRoots(did)
	require.NoError(t, err)
	require.Equal(t, []string{did}, got)
}

func TestParseValidParentTrustRoots_ToleratesExtraWhitespace(t *testing.T) {
	got, err := parseValidParentTrustRoots("  " + keyHex(t) + "  ,  " + keyHex(t) + "  ")
	require.NoError(t, err)
	require.Len(t, got, 2)
}

func TestParseValidParentTrustRoots_RejectsEmptyInput(t *testing.T) {
	_, err := parseValidParentTrustRoots("")
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty input")
}

func TestParseValidParentTrustRoots_RejectsMalformedHex(t *testing.T) {
	_, err := parseValidParentTrustRoots("not-hex-at-all")
	require.Error(t, err)
}

func TestParseValidParentTrustRoots_RejectsWrongLengthPubkey(t *testing.T) {
	_, err := parseValidParentTrustRoots(hex.EncodeToString(make([]byte, 32)))
	require.Error(t, err)
	require.Contains(t, err.Error(), "33 bytes")
}

func TestParseValidParentTrustRoots_IgnoresEmptyComponents(t *testing.T) {
	got, err := parseValidParentTrustRoots(keyHex(t) + ",,")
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
