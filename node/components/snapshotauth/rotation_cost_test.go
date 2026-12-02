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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// A grant is checked against the authorities its issuer names *now*, because
// a UCAN 1.0 delegation carries no issuance time and one it declared itself
// would let a retired key backdate its way back in.
//
// The cost of that is here, and it is sharp: rotating an identity's key
// withdraws every grant it has issued, however far from expiry. Rotation is
// the emergency stop for an identity, never routine maintenance, and an
// operator who rotates has to reissue to every node at the same time.
func TestRotation_WithdrawsEveryOutstandingGrant(t *testing.T) {
	root, cur, next := mintLog(t)
	node, _ := selfIdentity(t)

	exp := rotatedAt.Add(365 * 24 * time.Hour).Unix()
	grant, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer: root.DID, Audience: node.DID, Subject: root.DID,
		Command: CommandSnapshot, Nonce: []byte("n"), Expires: &exp,
	}, scid.LocalSigner(cur))
	require.NoError(t, err)

	_, err = AcceptBundle([][]byte{grant}, []string{root.DID}, node.DID,
		CommandAdvertise, mintedAt, logOf(root.Doc), nil)
	require.NoError(t, err, "live before the rotation")

	rotated := rotate(t, root, next)
	_, err = AcceptBundle([][]byte{grant}, []string{root.DID}, node.DID,
		CommandAdvertise, rotatedAt.Add(time.Hour), logOf(root.Doc, rotated), nil)
	require.Error(t, err,
		"the key that signed it is no longer the identity, so the grant goes with it")
}
