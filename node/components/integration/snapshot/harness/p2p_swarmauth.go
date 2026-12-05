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

package harness

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/swarmauth"
)

// attachSwarmSocket gives this node's torrent client its only way in and out.
//
// Both halves come from the development root, whose signing key is published:
// the node grants itself a chain under it, and judges others against it. That
// is what lets two harness nodes admit each other with no wiring between them,
// and a stranger rooted anywhere else be refused.
func (n *P2PNode) attachSwarmSocket() {
	n.T.Helper()

	identity, _, err := snapshotauth.EnsureNodeIdentity(context.Background(),
		n.Dirs.DataDir, "", n.nodeKey(), nil, n.logger)
	require.NoError(n.T, err)
	require.NotNil(n.T, identity)
	n.identity = identity

	grantor := snapshotauth.DevGrantor()
	require.NotNil(n.T, grantor)
	bundles := &snapshotauth.BundleSource{
		Identity: identity,
		Grantor:  grantor,
		Grants: []snapshotauth.GrantSpec{
			{Command: snapshotauth.CommandAdvertise},
			{Command: snapshotauth.CommandSwarmJoin},
		},
	}

	socket, err := swarmauth.Listen(n.ctx, swarmauth.Config{
		Addr:   "127.0.0.1:0",
		DID:    identity.DID,
		Signer: scid.LocalSigner(n.nodeKey()),
		Bundle: func(ctx context.Context) ([]byte, error) { return bundles.Bundle(ctx, time.Now()) },
		Gate: swarmauth.Gate{
			Roots:   []string{grantor.DID},
			Command: snapshotauth.CommandSwarmJoin,
		},
		Logger: n.logger,
	})
	require.NoError(n.T, err)

	n.swarmSock = socket
	n.dCore.AttachSwarmSocket(socket)
}

// NewP2PNodeForkPrivate is a fork node: a closed swarm for its own files,
// and a public TCP socket for the files private does not claim.
func NewP2PNodeForkPrivate(t *testing.T, logger log.Logger, private func(metainfo.Hash) bool) *P2PNode {
	t.Helper()
	n := NewP2PNodeWithSwarmAuth(t, logger)
	pub, err := swarmauth.ListenPublic(n.ctx, "127.0.0.1:0", private)
	require.NoError(t, err)
	n.publicTCP = pub
	n.dCore.AttachPublicSocket(pub)
	return n
}

// PublicTCPAddr is where anyone reaches a fork node's public files.
func (n *P2PNode) PublicTCPAddr() net.Addr {
	n.T.Helper()
	require.NotNil(n.T, n.publicTCP, "this node has no public socket")
	return n.publicTCP.Addr()
}

// SwarmSocketAddr is where peers reach this node's closed swarm.
func (n *P2PNode) SwarmSocketAddr() string {
	n.T.Helper()
	require.NotNil(n.T, n.swarmSock, "this node is not on a closed swarm")
	return n.swarmSock.Addr().String()
}
