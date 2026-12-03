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

package snapshotauth

import (
	"crypto/ecdsa"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

type proofStore map[string][]byte

func (s proofStore) add(t *testing.T, raw []byte) string {
	t.Helper()
	c, err := ucan.CID(raw)
	require.NoError(t, err)
	s[c] = raw
	return c
}

func (s proofStore) get(c string) ([]byte, bool) {
	raw, ok := s[c]
	return raw, ok
}

func invoke(t *testing.T, issuerDID string, key *ecdsa.PrivateKey, subjectDID, audienceDID, command string, prf ...string) []byte {
	t.Helper()
	exp := beforeRotation.Add(5 * time.Minute).Unix()
	raw, err := ucan.SealInvocation(t.Context(), &ucan.Invocation{
		Issuer: issuerDID, Subject: subjectDID, Audience: audienceDID,
		Command: command, Proofs: prf, Expires: &exp,
	}, scid.LocalSigner(key))
	require.NoError(t, err)
	return raw
}

type invocationWorld struct {
	root, caller, server *scid.Genesis
	rootKey, callerKey   *ecdsa.PrivateKey
	proofs               proofStore
	grant                string
}

func newInvocationWorld(t *testing.T, granted string) *invocationWorld {
	w := &invocationWorld{proofs: proofStore{}}
	w.root, w.rootKey, _ = mintLog(t)
	w.caller, w.callerKey, _ = mintLog(t)
	w.server, _, _ = mintLog(t)
	w.grant = w.proofs.add(t, grant(t, w.root.DID, w.rootKey, w.caller.DID, w.root.DID, granted))
	return w
}

func (w *invocationWorld) claim(command string) InvocationClaim {
	return InvocationClaim{Audience: w.server.DID, Command: command, At: beforeRotation, MaxLifetime: 15 * time.Minute}
}

func (w *invocationWorld) verify(raw []byte, claim InvocationClaim) (*ucan.Invocation, []*ucan.Delegation, error) {
	return VerifyInvocation(raw, w.proofs.get, claim, logsOf(w.root, w.caller, w.server), nil)
}

func TestVerifyInvocation_AcceptsACallerGrantedByTheSubject(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant)

	inv, chain, err := w.verify(raw, w.claim("/initiate/rpc/eth"))
	require.NoError(t, err)
	require.Equal(t, w.caller.DID, inv.Issuer)
	require.Len(t, chain, 1)
	require.Equal(t, w.root.DID, chain[0].Issuer)
}

// A proof named by CID that the server does not hold is asked for, not
// treated as a failed check: the caller may send it.
func TestVerifyInvocation_ReportsTheProofsItDoesNotHold(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant)
	delete(w.proofs, w.grant)

	_, _, err := w.verify(raw, w.claim("/initiate/rpc/eth"))
	var missing *MissingProofsError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, []string{w.grant}, missing.CIDs)
}

// A token addressed to one server must not be accepted by another that saw it.
func TestVerifyInvocation_RefusesAnInvocationForAnotherServer(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	other, _, _ := mintLog(t)
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, other.DID, "/initiate/rpc/eth", w.grant)

	_, _, err := w.verify(raw, w.claim("/initiate/rpc/eth"))
	require.ErrorContains(t, err, "addressed")
}

func TestVerifyInvocation_RefusesACommandTheGrantDoesNotCover(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/map", w.grant)

	_, _, err := w.verify(raw, w.claim("/initiate/map"))
	require.Error(t, err)
}

// The server decides which command its route performs; an invocation of a
// different command is not a request for this one.
func TestVerifyInvocation_RefusesACommandOtherThanTheOneAsked(t *testing.T) {
	w := newInvocationWorld(t, "/initiate")
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/map", w.grant)

	_, _, err := w.verify(raw, w.claim("/initiate/rpc/eth"))
	require.Error(t, err)
}

// A grant proves authority only for its audience. Anyone else presenting it
// is presenting someone else's authority.
func TestVerifyInvocation_RefusesProofsGrantedToSomeoneElse(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	thief, thiefKey, _ := mintLog(t)
	raw := invoke(t, thief.DID, thiefKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant)

	_, _, err := VerifyInvocation(raw, w.proofs.get, w.claim("/initiate/rpc/eth"), logsOf(w.root, w.caller, w.server, thief), nil)
	require.Error(t, err)
}

// Every proof named has to be on the path; a stray one is not the spec's
// strict sequence and is refused rather than ignored.
func TestVerifyInvocation_RefusesAProofOffThePath(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	stranger, _, _ := mintLog(t)
	stray := w.proofs.add(t, grant(t, w.root.DID, w.rootKey, stranger.DID, w.root.DID, "/initiate/rpc"))
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant, stray)

	_, _, err := VerifyInvocation(raw, w.proofs.get, w.claim("/initiate/rpc/eth"), logsOf(w.root, w.caller, w.server, stranger), nil)
	require.Error(t, err)
}

func TestVerifyInvocation_RefusesALifetimeBeyondTheMaximum(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.callerKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant)
	claim := w.claim("/initiate/rpc/eth")
	claim.MaxLifetime = time.Minute

	_, _, err := w.verify(raw, claim)
	require.ErrorContains(t, err, "lifetime")
}

// An invocation made on the issuer's own authority needs no proofs; what it
// may do is the server's call, which is why the chain comes back empty.
func TestVerifyInvocation_AcceptsASelfIssuedInvocation(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.callerKey, w.caller.DID, w.server.DID, "/initiate/receipt")

	inv, chain, err := w.verify(raw, w.claim("/initiate/receipt"))
	require.NoError(t, err)
	require.Equal(t, w.caller.DID, inv.Subject)
	require.Empty(t, chain)
}

func TestVerifyInvocation_RefusesASignatureByAnotherIdentity(t *testing.T) {
	w := newInvocationWorld(t, "/initiate/rpc")
	raw := invoke(t, w.caller.DID, w.rootKey, w.root.DID, w.server.DID, "/initiate/rpc/eth", w.grant)

	_, _, err := w.verify(raw, w.claim("/initiate/rpc/eth"))
	require.Error(t, err)
}
