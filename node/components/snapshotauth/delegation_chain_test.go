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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

func logsOf(gs ...*scid.Genesis) LogResolver {
	return func(id string) ([]map[string]any, error) {
		for _, g := range gs {
			if g.SCID == id {
				return []map[string]any{g.Doc}, nil
			}
		}
		return nil, fmt.Errorf("no log for %s", id)
	}
}

// grant seals one hop: issuer delegates command over subject to audience.
func grant(t *testing.T, issuerDID string, key *ecdsa.PrivateKey, audienceDID, subjectDID, command string) []byte {
	t.Helper()
	raw, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   issuerDID,
		Audience: audienceDID,
		Subject:  subjectDID,
		Command:  command,
		Nonce:    []byte(command + audienceDID),
	}, scid.LocalSigner(key))
	require.NoError(t, err)
	return raw
}

// root -> operator -> node is the natural federated shape, and the one an
// operator supplying a correctly chained delegation actually has.
func TestVerifyChain_AcceptsTwoHopsToTheAudience(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{
		grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot"),
		grant(t, op.DID, opKey, node.DID, root.DID, "/snapshot/advertise"),
	}

	chain, err := VerifyChain(bundle, ChainClaim{
		Root:     root.DID,
		Audience: node.DID,
		Command:  "/snapshot/advertise",
		At:       beforeRotation,
	}, logsOf(root, op, node), nil)
	require.NoError(t, err)
	require.Len(t, chain, 2)
	require.Equal(t, root.DID, chain[0].Issuer)
	require.Equal(t, node.DID, chain[1].Audience)
}

func TestVerifyChain_AcceptsASingleHop(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{grant(t, root.DID, rootKey, node.DID, root.DID, "/snapshot/advertise")}

	chain, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, logsOf(root, node), nil)
	require.NoError(t, err)
	require.Len(t, chain, 1)
}

// A bundle is an untrusted bag of tokens. Nothing links the hops but the
// identities themselves, so a gap must not be bridged.
func TestVerifyChain_RefusesABrokenLink(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	stranger, _, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{
		grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot"),
		// issued by the operator but to nobody the root reached
		grant(t, op.DID, opKey, stranger.DID, root.DID, "/snapshot/advertise"),
	}

	_, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, logsOf(root, op, stranger, node), nil)
	require.Error(t, err)
}

// The bundle has to start where trust already is. A self-issued chain proves
// only that its author can sign.
func TestVerifyChain_RefusesAChainThatDoesNotStartAtTheRoot(t *testing.T) {
	root, _, _ := mintLog(t)
	impostor, impostorKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{grant(t, impostor.DID, impostorKey, node.DID, impostor.DID, "/snapshot/advertise")}

	_, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, logsOf(root, impostor, node), nil)
	require.Error(t, err)
}

// Authority only ever narrows. A hop that hands on more than it was given is
// the whole reason a chain is checked rather than just its last link.
func TestVerifyChain_RefusesAHopThatWidensTheCommand(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{
		grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot/advertise"),
		grant(t, op.DID, opKey, node.DID, root.DID, "/snapshot"),
	}

	_, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot", At: beforeRotation,
	}, logsOf(root, op, node), nil)
	require.Error(t, err)
}

// Every link has to cover what is being claimed, not merely be in the chain.
func TestVerifyChain_RefusesAClaimNoLinkCovers(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{grant(t, root.DID, rootKey, node.DID, root.DID, "/snapshot/advertise")}

	_, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/publish", At: beforeRotation,
	}, logsOf(root, node), nil)
	require.Error(t, err)
}

// sub names what the authority is over. A hop that changes it is delegating
// something it was never given, however well the identities line up.
func TestVerifyChain_RefusesAChangeOfSubject(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{
		grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot"),
		grant(t, op.DID, opKey, node.DID, op.DID, "/snapshot/advertise"),
	}

	_, err := VerifyChain(bundle, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, logsOf(root, op, node), nil)
	require.Error(t, err)
}

// Revoking one link breaks every chain through it, and only those.
func TestVerifyChain_RefusesARevokedLink(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	first := grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot")
	bundle := [][]byte{first, grant(t, op.DID, opKey, node.DID, root.DID, "/snapshot/advertise")}
	resolve := logsOf(root, op, node)
	claim := ChainClaim{Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation}

	_, err := VerifyChain(bundle, claim, resolve, NewRevocationStore())
	require.NoError(t, err)

	target, err := ucan.CID(first)
	require.NoError(t, err)
	store := NewRevocationStore()
	require.NoError(t, store.Accept(revocationOf(t, root.DID, target, rootKey), beforeRotation, resolve))

	_, err = VerifyChain(bundle, claim, resolve, store)
	require.Error(t, err)
}

// Carrying the delegations rather than references to them costs bytes on
// every hop, and that cost is the whole argument against a bundle. One hop is
// ~384 bytes, of which 174 are the three DIDs, so even the deepest chain the
// walk will follow stays far inside any sidecar. The budget is here so that
// stays true if the envelope grows.
func TestBundle_CostsLittleEnoughToCarryInline(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, _, _ := mintLog(t)

	hop := grant(t, root.DID, rootKey, op.DID, root.DID, "/snapshot/advertise")
	require.Less(t, len(hop), 512, "one hop")
	require.Less(t, MaxChainDepth*len(hop), 8<<10, "the deepest chain the walk follows")
}

// The bundle comes from whoever is making the claim, so the search it drives
// has to be finite however long a chain it describes.
func TestVerifyChain_RefusesAChainDeeperThanTheBound(t *testing.T) {
	type identity struct {
		g   *scid.Genesis
		key *ecdsa.PrivateKey
	}
	hops := MaxChainDepth + 1
	ids := make([]identity, 0, hops+1)
	logs := make([]*scid.Genesis, 0, hops+1)
	for i := 0; i <= hops; i++ {
		g, key, _ := mintLog(t)
		ids = append(ids, identity{g, key})
		logs = append(logs, g)
	}

	subject := ids[0].g.DID
	bundle := make([][]byte, 0, hops)
	for i := range hops {
		bundle = append(bundle, grant(t, ids[i].g.DID, ids[i].key, ids[i+1].g.DID, subject, "/snapshot/advertise"))
	}

	_, err := VerifyChain(bundle, ChainClaim{
		Root:     subject,
		Audience: ids[hops].g.DID,
		Command:  "/snapshot/advertise",
		At:       beforeRotation,
	}, logsOf(logs...), nil)
	require.ErrorContains(t, err, "hops")
}

// A policy narrows what a grant allows. Nothing here evaluates one yet, so a
// grant carrying one must not be read as the wider grant without it.
func TestVerifyChain_RefusesAGrantWithAPolicyNothingEvaluates(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	narrowed, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   root.DID,
		Audience: node.DID,
		Subject:  root.DID,
		Command:  "/snapshot/advertise",
		Policy:   []any{[]any{"==", ".chain", "hoodi"}},
		Nonce:    []byte("narrowed"),
	}, scid.LocalSigner(rootKey))
	require.NoError(t, err)

	_, err = VerifyChain([][]byte{narrowed}, ChainClaim{
		Root: root.DID, Audience: node.DID, Command: "/snapshot/advertise", At: beforeRotation,
	}, logsOf(root, node), nil)
	require.ErrorContains(t, err, "policy")
}
