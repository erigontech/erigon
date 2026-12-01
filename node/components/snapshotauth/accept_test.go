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
	"testing"
	"time"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"

	"github.com/stretchr/testify/require"
)

// A consumer trusts several roots and does not know which one a peer sits
// under until the bundle is walked.
func TestAcceptBundle_FindsTheRootThatVouches(t *testing.T) {
	unrelated, _, _ := mintLog(t)
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{grant(t, root.DID, rootKey, node.DID, root.DID, CommandAdvertise)}

	got, err := AcceptBundle(bundle, []string{unrelated.DID, root.DID}, node.DID,
		CommandAdvertise, beforeRotation, logsOf(unrelated, root, node), nil)
	require.NoError(t, err)
	require.Equal(t, root.DID, got.Root)
}

// The vote counts under the principal the root delegated to, not under the
// peer. A fleet of nodes under one operator is one voice, which is the whole
// point of an identity-addressed chain.
func TestAcceptBundle_VoteCountsUnderThePrincipalTheRootNamed(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	op, opKey, _ := mintLog(t)
	nodeA, _, _ := mintLog(t)
	nodeB, _, _ := mintLog(t)

	rootToOp := grant(t, root.DID, rootKey, op.DID, root.DID, CommandSnapshot)
	logs := logsOf(root, op, nodeA, nodeB)

	a, err := AcceptBundle([][]byte{rootToOp, grant(t, op.DID, opKey, nodeA.DID, root.DID, CommandAdvertise)},
		[]string{root.DID}, nodeA.DID, CommandAdvertise, beforeRotation, logs, nil)
	require.NoError(t, err)

	b, err := AcceptBundle([][]byte{rootToOp, grant(t, op.DID, opKey, nodeB.DID, root.DID, CommandAdvertise)},
		[]string{root.DID}, nodeB.DID, CommandAdvertise, beforeRotation, logs, nil)
	require.NoError(t, err)

	require.Equal(t, op.DID, a.Voter)
	require.Equal(t, a.Voter, b.Voter, "two hosts under one operator are one voice")
}

// With a single hop the peer is the principal the root named, so it votes as
// itself.
func TestAcceptBundle_ASingleHopVotesAsItself(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	got, err := AcceptBundle([][]byte{grant(t, root.DID, rootKey, node.DID, root.DID, CommandAdvertise)},
		[]string{root.DID}, node.DID, CommandAdvertise, beforeRotation, logsOf(root, node), nil)
	require.NoError(t, err)
	require.Equal(t, node.DID, got.Voter)
}

func TestAcceptBundle_RefusesWhenNoRootVouches(t *testing.T) {
	root, _, _ := mintLog(t)
	impostor, impostorKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	bundle := [][]byte{grant(t, impostor.DID, impostorKey, node.DID, impostor.DID, CommandAdvertise)}

	_, err := AcceptBundle(bundle, []string{root.DID}, node.DID,
		CommandAdvertise, beforeRotation, logsOf(root, impostor, node), nil)
	require.Error(t, err)
}

// A self-signed credential reaches only its own identity, so a consumer
// trusting a real root never accepts it.
func TestAcceptBundle_RefusesASelfSignedCredential(t *testing.T) {
	root, _, _ := mintLog(t)
	node, nodeKey, _ := mintLog(t)

	self, err := MintSelfAuthority(t.Context(), node.DID, scid.LocalSigner(nodeKey), CommandAdvertise, beforeRotation.Add(time.Hour))
	require.NoError(t, err)

	_, err = AcceptBundle([][]byte{self}, []string{root.DID}, node.DID,
		CommandAdvertise, beforeRotation, logsOf(root, node), nil)
	require.Error(t, err)
}

func TestAcceptBundle_RefusesWithNoRootsConfigured(t *testing.T) {
	root, rootKey, _ := mintLog(t)
	node, _, _ := mintLog(t)

	_, err := AcceptBundle([][]byte{grant(t, root.DID, rootKey, node.DID, root.DID, CommandAdvertise)},
		nil, node.DID, CommandAdvertise, beforeRotation, logsOf(root, node), nil)
	require.ErrorContains(t, err, "no trust root")
}
