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

package ucan

import (
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

const (
	granterDID = "did:scid:vh:1:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK"
	granteeDID = "did:scid:vh:1:z6MkiTBz1ymuepAQ4HEHYSF1H8quG5GLVVQR3djdX3mDooWp"
)

func sampleDelegation() *Delegation {
	return &Delegation{
		Issuer:   granterDID,
		Audience: granteeDID,
		Subject:  granterDID,
		Command:  "/snapshot/advertise",
		Nonce:    []byte{0x01, 0x02, 0x03, 0x04},
		Expires:  int64Ptr(1764600000),
	}
}

func int64Ptr(v int64) *int64 { return &v }

func TestEnvelope_RoundTrips(t *testing.T) {
	d := sampleDelegation()
	raw, err := Encode(d, scid.Secp256k1, []byte("not-a-real-signature"))
	require.NoError(t, err)

	back, sig, err := Decode(raw)
	require.NoError(t, err)
	require.Equal(t, []byte("not-a-real-signature"), sig)
	require.Equal(t, d.Issuer, back.Issuer)
	require.Equal(t, d.Audience, back.Audience)
	require.Equal(t, d.Command, back.Command)
	require.Equal(t, d.Nonce, back.Nonce)
	require.Equal(t, *d.Expires, *back.Expires)
}

// The signature is over the payload, so two encodings of the same
// delegation have to be the same bytes or nothing verifies twice.
func TestEnvelope_EncodingIsDeterministic(t *testing.T) {
	a, err := Encode(sampleDelegation(), scid.Secp256k1, []byte("sig"))
	require.NoError(t, err)
	b, err := Encode(sampleDelegation(), scid.Secp256k1, []byte("sig"))
	require.NoError(t, err)
	require.Equal(t, a, b)
}

// A reader has to know what it is holding before it interprets it, and
// the tag is where UCAN 1.0 says so.
func TestEnvelope_CarriesTheDelegationTag(t *testing.T) {
	raw, err := Encode(sampleDelegation(), scid.Secp256k1, []byte("sig"))
	require.NoError(t, err)
	require.Contains(t, string(raw), DelegationTag)
}

func TestEnvelope_RefusesAnotherTag(t *testing.T) {
	raw, err := Encode(sampleDelegation(), scid.Secp256k1, []byte("sig"))
	require.NoError(t, err)
	swapped := []byte(replaceOnce(string(raw), DelegationTag, "ucan/inv@1.0.0"))

	_, _, err = Decode(swapped)
	require.Error(t, err)
}

// iss and aud name identities. A bare key is not one, and accepting it
// would reintroduce the thing the DID model exists to remove.
func TestEnvelope_RefusesAKeyWhereADIDBelongs(t *testing.T) {
	d := sampleDelegation()
	d.Issuer = "02a1b2c3d4e5f6071829384a5b6c7d8e9fa0b1c2d3e4f5061728394a5b6c7d8e9f"

	_, err := Encode(d, scid.Secp256k1, []byte("sig"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "did:")
}

func TestEnvelope_RequiresACommand(t *testing.T) {
	d := sampleDelegation()
	d.Command = ""
	_, err := Encode(d, scid.Secp256k1, []byte("sig"))
	require.Error(t, err)
}

func replaceOnce(s, from, to string) string {
	i := indexOf(s, from)
	if i < 0 {
		return s
	}
	return s[:i] + to + s[i+len(from):]
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// pol and nonce are required by the spec as an array and as bytes, so a
// delegation that sets neither must still carry them as such, not as null.
func TestEnvelope_WritesAnEmptyPolicyAndNonceAsTheSpecTypes(t *testing.T) {
	d := sampleDelegation()
	d.Policy = nil
	d.Nonce = nil
	raw, err := Encode(d, scid.Secp256k1, []byte("sig"))
	require.NoError(t, err)

	payload, _, _, _, err := splitEnvelope(raw, DelegationTag)
	require.NoError(t, err)
	var fields map[string]cbor.RawMessage
	require.NoError(t, cbor.Unmarshal(payload, &fields))
	require.Equal(t, cbor.RawMessage{0x80}, fields["pol"], "empty array")
	require.Equal(t, cbor.RawMessage{0x40}, fields["nonce"], "empty byte string")
}
