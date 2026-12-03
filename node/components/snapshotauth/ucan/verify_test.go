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
	"crypto/ecdsa"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func keyPair(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return k, crypto.CompressPubkey(&k.PublicKey)
}

var issuedAt = time.Unix(1764550000, 0).UTC()

func TestVerify_AcceptsASignatureFromANamedAuthority(t *testing.T) {
	key, pub := keyPair(t)

	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	d, err := Verify(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)
	require.Equal(t, granterDID, d.Issuer)
	require.Equal(t, "/snapshot/advertise", d.Command)
}

func TestVerify_RefusesAKeyTheAuthoritySetDoesNotName(t *testing.T) {
	key, _ := keyPair(t)
	_, strangerPub := keyPair(t)

	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = Verify(raw, [][]byte{strangerPub}, issuedAt)
	require.Error(t, err)
}

// The signature covers the payload, so changing what was granted after it was
// signed has to stop verifying.
func TestVerify_RefusesATamperedPayload(t *testing.T) {
	key, pub := keyPair(t)

	d := sampleDelegation()
	raw, err := Seal(t.Context(), d, scid.LocalSigner(key))
	require.NoError(t, err)

	_, sig, err := Decode(raw)
	require.NoError(t, err)
	d.Command = "/snapshot/publish"
	tampered, err := Encode(d, scid.Secp256k1, sig)
	require.NoError(t, err)

	_, err = Verify(tampered, [][]byte{pub}, issuedAt)
	require.Error(t, err)
}

func TestVerify_RefusesOutsideTheValidityWindow(t *testing.T) {
	key, pub := keyPair(t)

	d := sampleDelegation()
	notBefore := issuedAt.Unix()
	d.NotBefore = &notBefore
	expires := issuedAt.Add(time.Hour).Unix()
	d.Expires = &expires

	raw, err := Seal(t.Context(), d, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = Verify(raw, [][]byte{pub}, issuedAt.Add(-time.Second))
	require.Error(t, err, "not valid before nbf")

	_, err = Verify(raw, [][]byte{pub}, issuedAt.Add(2*time.Hour))
	require.Error(t, err, "not valid after exp")

	_, err = Verify(raw, [][]byte{pub}, issuedAt.Add(time.Minute))
	require.NoError(t, err)
}

// exp is required by UCAN 1.0 but may be null, which is how a delegation says
// it never expires. Treating a missing value as expired would void them all.
func TestVerify_AcceptsADelegationThatNeverExpires(t *testing.T) {
	key, pub := keyPair(t)

	d := sampleDelegation()
	d.Expires = nil
	raw, err := Seal(t.Context(), d, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = Verify(raw, [][]byte{pub}, issuedAt.AddDate(10, 0, 0))
	require.NoError(t, err)
}

func TestVerify_RefusesAnEmptyAuthoritySet(t *testing.T) {
	key, _ := keyPair(t)

	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = Verify(raw, nil, issuedAt)
	require.Error(t, err)
}

// Re-ordering the body's keys leaves a delegation that decodes the same and
// whose signature still checks out against the canonical rendering, but whose
// bytes — and so whose CID — are different. Proofs are addressed by CID, so
// one delegation has to have one encoding.
func TestVerify_RefusesANonCanonicalEnvelope(t *testing.T) {
	key, pub := keyPair(t)

	raw, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)
	_, err = Verify(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)

	_, err = Verify(withReorderedBody(t, raw, DelegationTag), [][]byte{pub}, issuedAt)
	require.Error(t, err)
}

func withReorderedBody(t *testing.T, raw []byte, tag string) []byte {
	t.Helper()
	var outer []cbor.RawMessage
	require.NoError(t, cbor.Unmarshal(raw, &outer))
	var body map[string]cbor.RawMessage
	require.NoError(t, cbor.Unmarshal(outer[1], &body))

	enc, err := deterministic()
	require.NoError(t, err)
	tagKey, err := enc.Marshal(tag)
	require.NoError(t, err)
	headerKey, err := enc.Marshal("h")
	require.NoError(t, err)

	swapped := []byte{0xa2}
	swapped = append(swapped, tagKey...)
	swapped = append(swapped, body[tag]...)
	swapped = append(swapped, headerKey...)
	swapped = append(swapped, body["h"]...)

	out, err := enc.Marshal([]any{outer[0], cbor.RawMessage(swapped)})
	require.NoError(t, err)
	return out
}
