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

package swarmauth

import (
	"crypto/ecdsa"
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

var handshakeAt = time.Unix(1700000000, 0).UTC()

func keyPair(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return key, crypto.CompressPubkey(&key.PublicKey)
}

// authority returns two generations of a fresh post-quantum authority chain.
func authority(t *testing.T) (cur, next scid.Signer) {
	t.Helper()
	seed := make([]byte, scid.MinSeedLen)
	_, err := rand.Read(seed)
	require.NoError(t, err)
	ring := scid.SeedKeyring{Seed: seed}
	cur, err = ring.At(t.Context(), 0)
	require.NoError(t, err)
	next, err = ring.At(t.Context(), 1)
	require.NoError(t, err)
	return cur, next
}

// newRoot is the operator's identity: the one a member's grant has to reach.
func newRoot(t *testing.T) (log []map[string]any, did string, signer scid.Signer) {
	t.Helper()
	cur, next := authority(t)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: "fork", GenesisHash: crypto.Keccak256Hash([]byte("fork"))},
		UpdateKeys:    [][]byte{cur.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(next.PublicKey())},
		Time:          handshakeAt.Add(-time.Hour),
	})
	require.NoError(t, err)
	return []map[string]any{g.Doc}, g.DID, cur
}

// newMember is a node identity bound to the devp2p key it signs a hello with.
func newMember(t *testing.T) (log []map[string]any, did string, node scid.Signer) {
	t.Helper()
	cur, next := authority(t)
	nodeKey, nodePub := keyPair(t)
	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{cur.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(next.PublicKey())},
		NodeKeys:      [][]byte{nodePub},
		Time:          handshakeAt.Add(-time.Hour),
	})
	require.NoError(t, err)
	return []map[string]any{g.Doc}, g.DID, scid.LocalSigner(nodeKey)
}

// grantedBundle is what the operator hands the member, and what the member
// already publishes: its own log first, then the chain reaching the root.
func grantedBundle(t *testing.T, rootLog []map[string]any, rootSigner scid.Signer,
	memberLog []map[string]any, memberDID, command string,
) []byte {
	t.Helper()
	rootState, err := scid.VerifyLog(rootLog)
	require.NoError(t, err)
	grant, err := snapshotauth.MintGrant(t.Context(), scid.DIDPrefix+rootState.SCID, memberDID, command, rootSigner, handshakeAt.Add(time.Hour))
	require.NoError(t, err)
	rootBytes, err := scid.MarshalLog(rootLog)
	require.NoError(t, err)
	memberBytes, err := scid.MarshalLog(memberLog)
	require.NoError(t, err)
	raw, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{grant},
		Logs:        [][]byte{memberBytes, rootBytes},
	})
	require.NoError(t, err)
	return raw
}

func TestAdmit_LetsInAMemberTheRootGranted(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)
	exporter := []byte("this-tls-session")

	hello, err := Greet(t.Context(), memberDID, memberNode, bundle, exporter)
	require.NoError(t, err)

	gate := Gate{Roots: []string{rootDID}, Command: snapshotauth.CommandSwarmJoin}
	member, err := gate.Admit(hello, exporter, handshakeAt)
	require.NoError(t, err)
	require.Equal(t, memberDID, member.DID)
	require.Equal(t, rootDID, member.Root)
	require.Equal(t, memberDID, member.Voter)
}

// The hello binds the devp2p key, which is secp256k1 by protocol, so it must
// still verify on a chain that accepts only post-quantum identities.
func TestAdmit_UnderAPostQuantumPolicy(t *testing.T) {
	scid.AcceptOnly(scid.Hybrid)
	t.Cleanup(func() { scid.AcceptOnly() })
	rootLog, rootDID, rootSigner := newRoot(t)
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)
	exporter := []byte("this-tls-session")

	hello, err := Greet(t.Context(), memberDID, memberNode, bundle, exporter)
	require.NoError(t, err)
	gate := Gate{Roots: []string{rootDID}, Command: snapshotauth.CommandSwarmJoin}
	member, err := gate.Admit(hello, exporter, handshakeAt)
	require.NoError(t, err)
	require.Equal(t, memberDID, member.DID)
}

// The hello is signed over the TLS exporter, so one captured from another
// connection cannot be replayed onto this one.
func TestAdmit_RefusesAHelloSignedForAnotherSession(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)

	hello, err := Greet(t.Context(), memberDID, memberNode, bundle, []byte("the-session-it-signed"))
	require.NoError(t, err)

	gate := Gate{Roots: []string{rootDID}, Command: snapshotauth.CommandSwarmJoin}
	_, err = gate.Admit(hello, []byte("the-session-it-arrived-on"), handshakeAt)
	require.ErrorContains(t, err, "another session")
}

// A grant names an identity, so a peer holding one must also show that the
// identity binds the key it speaks with — otherwise the grant is a bearer
// token anyone who saw it could present.
func TestAdmit_RefusesAKeyTheIdentityDoesNotBind(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	memberLog, memberDID, _ := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)
	stranger, _ := keyPair(t)
	exporter := []byte("this-tls-session")

	hello, err := Greet(t.Context(), memberDID, scid.LocalSigner(stranger), bundle, exporter)
	require.NoError(t, err)

	gate := Gate{Roots: []string{rootDID}, Command: snapshotauth.CommandSwarmJoin}
	_, err = gate.Admit(hello, exporter, handshakeAt)
	require.ErrorContains(t, err, "does not bind")
}

func TestAdmit_RefusesAMemberNoConfiguredRootGranted(t *testing.T) {
	rootLog, _, rootSigner := newRoot(t)
	_, otherRootDID, _ := newRoot(t)
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)
	exporter := []byte("this-tls-session")

	hello, err := Greet(t.Context(), memberDID, memberNode, bundle, exporter)
	require.NoError(t, err)

	gate := Gate{Roots: []string{otherRootDID}, Command: snapshotauth.CommandSwarmJoin}
	_, err = gate.Admit(hello, exporter, handshakeAt)
	require.ErrorContains(t, err, "reaches no configured trust root")
}

// Admission is its own grant: being trusted to advertise manifests does not
// admit a peer to a private fork's transport.
func TestAdmit_RefusesAGrantForAnotherCommand(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, rootLog, rootSigner, memberLog, memberDID, snapshotauth.CommandAdvertise)
	exporter := []byte("this-tls-session")

	hello, err := Greet(t.Context(), memberDID, memberNode, bundle, exporter)
	require.NoError(t, err)

	gate := Gate{Roots: []string{rootDID}, Command: snapshotauth.CommandSwarmJoin}
	_, err = gate.Admit(hello, exporter, handshakeAt)
	require.Error(t, err)
}
