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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// The Task is the work, not the request for it: who asked, whom they asked,
// when it lapses and what proved it do not change what is to be done.
func TestTaskCID_NamesTheWorkNotTheRequest(t *testing.T) {
	a := sampleInvocation(t)
	b := sampleInvocation(t)
	b.Issuer = granterDID + "x"
	b.Audience = ""
	b.Expires = nil
	b.Proofs = nil

	ca, err := TaskCID(a)
	require.NoError(t, err)
	cb, err := TaskCID(b)
	require.NoError(t, err)
	require.Equal(t, ca, cb)

	b.Args = map[string]any{"method": "eth_getLogs"}
	cc, err := TaskCID(b)
	require.NoError(t, err)
	require.NotEqual(t, ca, cc)
}

func TestReceipt_RoundTripsAResult(t *testing.T) {
	key, pub := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)

	raw, err := SealReceipt(t.Context(), serverDID, scid.LocalSigner(key), ran, Result{OK: []byte{0xde, 0xad}}, nil)
	require.NoError(t, err)

	r, err := VerifyReceipt(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)
	require.Equal(t, serverDID, r.Executor)
	require.Equal(t, ran, r.Ran)
	require.Equal(t, []byte{0xde, 0xad}, r.Out.OK)
	require.Nil(t, r.Out.Error)
}

func TestReceipt_RoundTripsAnError(t *testing.T) {
	key, pub := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)

	raw, err := SealReceipt(t.Context(), serverDID, scid.LocalSigner(key), ran, Result{Error: "range not held"}, nil)
	require.NoError(t, err)

	r, err := VerifyReceipt(raw, [][]byte{pub}, issuedAt)
	require.NoError(t, err)
	require.Equal(t, "range not held", r.Out.Error)
	require.Nil(t, r.Out.OK)
}

// out is a union: exactly one of ok and error.
func TestReceipt_RefusesAResultThatIsNeitherOrBoth(t *testing.T) {
	key, _ := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)

	_, err = SealReceipt(t.Context(), serverDID, scid.LocalSigner(key), ran, Result{}, nil)
	require.Error(t, err)
	_, err = SealReceipt(t.Context(), serverDID, scid.LocalSigner(key), ran, Result{OK: 1, Error: "x"}, nil)
	require.Error(t, err)
}

// An ordinary invocation is a request, and must not be read as the answer to one.
func TestVerifyReceipt_RefusesAnInvocationOfAnotherCommand(t *testing.T) {
	key, pub := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)
	ranLink, err := link(ran)
	require.NoError(t, err)
	raw, err := SealInvocation(t.Context(), &Invocation{
		Issuer: serverDID, Subject: serverDID, Command: "/initiate/rpc/eth",
		Args: map[string]any{"ran": ranLink, "out": map[string]any{"ok": 1}},
	}, scid.LocalSigner(key))
	require.NoError(t, err)

	_, err = VerifyReceipt(raw, [][]byte{pub}, issuedAt)
	require.ErrorContains(t, err, "invokes")
}

// The executor speaks for itself: a receipt issued by anyone else, or
// addressed to anyone, is not the executor's assertion.
func TestVerifyReceipt_RefusesAReceiptNotIssuedOnTheExecutorsOwnAuthority(t *testing.T) {
	key, pub := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)
	ranLink, err := link(ran)
	require.NoError(t, err)
	args := map[string]any{"ran": ranLink, "out": map[string]any{"ok": 1}}

	for name, inv := range map[string]*Invocation{
		"issuer is not the subject": {Issuer: granteeDID, Subject: serverDID, Command: ReceiptCommand, Args: args},
		"addressed":                 {Issuer: serverDID, Subject: serverDID, Audience: granteeDID, Command: ReceiptCommand, Args: args},
	} {
		raw, err := SealInvocation(t.Context(), inv, scid.LocalSigner(key))
		require.NoError(t, err, name)
		_, err = VerifyReceipt(raw, [][]byte{pub}, issuedAt)
		require.Error(t, err, name)
	}
}

func TestVerifyReceipt_RefusesAfterTheExecutorStopsUpholdingIt(t *testing.T) {
	key, pub := keyPair(t)
	ran, err := TaskCID(sampleInvocation(t))
	require.NoError(t, err)
	exp := issuedAt.Add(time.Hour).Unix()

	raw, err := SealReceipt(t.Context(), serverDID, scid.LocalSigner(key), ran, Result{OK: 1}, &exp)
	require.NoError(t, err)
	_, err = VerifyReceipt(raw, [][]byte{pub}, issuedAt.Add(2*time.Hour))
	require.Error(t, err)
}
