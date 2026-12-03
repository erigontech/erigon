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
	"crypto/ecdsa"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enr"
)

// PublishUnderIdentity makes this node publish the way a production node
// does: an identity of its own, a proof bundle saying who vouches for it, an
// attestation over the manifest bytes it writes, and the identity's log
// alongside so a peer can check the claim.
//
// Without this a node publishes anonymously, which a trust-gated peer
// refuses — the claim is mandatory under trust, because a grant is addressed
// to an identity and there is no audience to match without one.
//
// The grant comes from the development root, whose signing key is published,
// so no per-node wiring is needed between harness nodes.
func (n *P2PNode) PublishUnderIdentity() *snapshotauth.NodeIdentity {
	n.T.Helper()

	identity, signer, err := snapshotauth.EnsureNodeIdentity(context.Background(),
		n.Dirs.DataDir, "", n.nodeKey(), nil, n.logger)
	require.NoError(n.T, err)
	require.NotNil(n.T, identity)
	require.NotNil(n.T, signer)

	bundles := &snapshotauth.BundleSource{
		Identity: identity,
		Grantor:  snapshotauth.DevGrantor(),
		Grants:   []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise}},
	}
	logBytes, err := scid.MarshalLog(identity.Log)
	require.NoError(n.T, err)

	pub := n.ensureV2Publisher()
	pub.SetDelegationSource(func() ([]byte, error) {
		return bundles.Bundle(context.Background(), time.Now())
	})
	pub.SetIdentityLogSource(func() ([]byte, error) { return logBytes, nil })
	pub.SetContentUCANMinter(func(tomlBytes []byte) ([]byte, error) {
		return snapshotauth.MintAttestation(context.Background(), identity.DID, signer,
			tomlBytes, time.Now().Add(snapshotauth.AttestationValidity))
	})

	// The record is how a peer learns which identity to hold this node to.
	locator, ok := snapshotauth.ENRLocator(identity)
	require.True(n.T, ok)
	n.SetDevP2PENREntry(locator)

	n.identity = identity
	return identity
}

// Identity is the identity this node publishes under, or nil if it publishes
// anonymously.
func (n *P2PNode) Identity() *snapshotauth.NodeIdentity { return n.identity }

// nodeKey is the devp2p key this node's sentry runs with — the key an
// identity binds, so a peer checking the claim is checking the key the
// handshake proved.
func (n *P2PNode) nodeKey() *ecdsa.PrivateKey { return n.privKey }

// PublishAndAdvertise publishes a generation and puts on the record exactly
// what the publisher said about it — including the hash of the attestation
// over those manifest bytes.
//
// Hand-building the record instead loses that hash, and a trust-gated peer
// then refuses the manifest for naming no attestation. Production never
// hand-builds it: the publisher feeds the record through its ENR updater.
func (n *P2PNode) PublishAndAdvertise() enr.Manifest {
	n.T.Helper()
	var advertised enr.Manifest
	_, err := n.ensureV2Publisher().Publish(n.ctx, n.Inventory, 0, func(m enr.Manifest) {
		advertised = m
	})
	require.NoError(n.T, err)
	require.NotEqual(n.T, [20]byte{}, advertised.InfoHash, "publish must name a manifest")

	_, btPort := n.LocalTorrentAddr()
	n.SetDevP2PENREntry(advertised)
	n.SetDevP2PENREntry(enr.BT(btPort))
	return advertised
}
