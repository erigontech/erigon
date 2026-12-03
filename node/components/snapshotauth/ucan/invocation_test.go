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
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

const serverDID = "did:scid:vh:1:z6MkuEcUjvWiZJqgrQqRUvuQhTBLtD8YwxJzWmCv4D4TpGqs"

func sampleInvocation(t *testing.T) *Invocation {
	t.Helper()
	key, _ := keyPair(t)
	grant, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)
	link, err := CID(grant)
	require.NoError(t, err)
	return &Invocation{
		Issuer:   granteeDID,
		Subject:  granterDID,
		Audience: serverDID,
		Command:  "/initiate/rpc/eth",
		Args:     map[string]any{"method": "eth_getBlockByNumber"},
		Proofs:   []string{link},
		Expires:  int64Ptr(issuedAt.Add(5 * time.Minute).Unix()),
	}
}

func TestInvocation_RoundTripsThroughItsSignature(t *testing.T) {
	key, pub := keyPair(t)
	inv := sampleInvocation(t)

	raw, err := SealInvocation(t.Context(), inv, scid.LocalSigner(key))
	require.NoError(t, err)

	back, err := VerifyInvocation(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)
	require.Equal(t, inv.Issuer, back.Issuer)
	require.Equal(t, inv.Subject, back.Subject)
	require.Equal(t, inv.Audience, back.Audience)
	require.Equal(t, inv.Command, back.Command)
	require.Equal(t, inv.Proofs, back.Proofs)
	require.Equal(t, "eth_getBlockByNumber", back.Args["method"])
}

// The spec types prf as links, which DAG-CBOR writes as tag 42 over a
// zero byte and the binary CID. A string would be a different token.
func TestInvocation_WritesProofsAsDAGCBORLinks(t *testing.T) {
	key, _ := keyPair(t)
	inv := sampleInvocation(t)
	raw, err := SealInvocation(t.Context(), inv, scid.LocalSigner(key))
	require.NoError(t, err)

	var prf []cbor.RawTag
	require.NoError(t, cbor.Unmarshal(mustField(t, raw, "prf"), &prf))
	require.Len(t, prf, 1)
	require.Equal(t, uint64(42), prf[0].Number)
}

func TestInvocation_WritesEmptyArgsAndNonceAsTheSpecTypes(t *testing.T) {
	key, _ := keyPair(t)
	inv := sampleInvocation(t)
	inv.Args = nil
	inv.Proofs = nil
	raw, err := SealInvocation(t.Context(), inv, scid.LocalSigner(key))
	require.NoError(t, err)

	require.Equal(t, cbor.RawMessage{0xa0}, mustField(t, raw, "args"))
	require.Equal(t, cbor.RawMessage{0x80}, mustField(t, raw, "prf"))
	require.Equal(t, cbor.RawMessage{0x40}, mustField(t, raw, "nonce"))
}

// The spec has aud name the executor only when it is not the subject.
func TestInvocation_RefusesAnAudienceThatIsTheSubject(t *testing.T) {
	key, _ := keyPair(t)
	inv := sampleInvocation(t)
	inv.Audience = inv.Subject
	_, err := SealInvocation(t.Context(), inv, scid.LocalSigner(key))
	require.Error(t, err)
}

func TestVerifyInvocation_RefusesAfterItExpires(t *testing.T) {
	key, pub := keyPair(t)
	raw, err := SealInvocation(t.Context(), sampleInvocation(t), scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyInvocation(raw, [][]byte{pub}, issuedAt.Add(time.Hour))
	require.ErrorContains(t, err, "expired")
}

func TestVerifyInvocation_RefusesAKeyTheAuthoritySetDoesNotName(t *testing.T) {
	key, _ := keyPair(t)
	_, stranger := keyPair(t)
	raw, err := SealInvocation(t.Context(), sampleInvocation(t), scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyInvocation(raw, [][]byte{stranger}, issuedAt)
	require.Error(t, err)
}

// A delegation grants and an invocation acts: neither may be read as the other.
func TestVerifyInvocation_RefusesADelegation(t *testing.T) {
	key, pub := keyPair(t)
	grant, err := Seal(t.Context(), sampleDelegation(), scid.LocalSigner(key))
	require.NoError(t, err)
	_, err = VerifyInvocation(grant, [][]byte{pub}, issuedAt)
	require.Error(t, err)

	inv, err := SealInvocation(t.Context(), sampleInvocation(t), scid.LocalSigner(key))
	require.NoError(t, err)
	_, err = Verify(inv, [][]byte{pub}, issuedAt)
	require.Error(t, err)
}

func TestCID_NamesAnInvocation(t *testing.T) {
	key, _ := keyPair(t)
	raw, err := SealInvocation(t.Context(), sampleInvocation(t), scid.LocalSigner(key))
	require.NoError(t, err)
	a, err := CID(raw)
	require.NoError(t, err)
	b, err := CID(raw)
	require.NoError(t, err)
	require.Equal(t, a, b)
}

func mustField(t *testing.T, raw []byte, name string) cbor.RawMessage {
	t.Helper()
	payload, _, _, _, err := splitEnvelope(raw, InvocationTag)
	require.NoError(t, err)
	var fields map[string]cbor.RawMessage
	require.NoError(t, cbor.Unmarshal(payload, &fields))
	f, ok := fields[name]
	require.True(t, ok, name)
	return f
}
