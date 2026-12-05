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

package manifest_exchange

import (
	"crypto/ecdsa"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// forkRoot is a fork chain's own authority: an identity the parent chain's
// root has granted, which is what lets a fork publish under trust its
// consumers already hold rather than asking them to pin something new.
type forkRoot struct {
	genesis *scid.Genesis
	key     *ecdsa.PrivateKey
}

func newForkRoot(t *testing.T) *forkRoot {
	t.Helper()
	g, key := mintChainIdentity(t)
	return &forkRoot{genesis: g, key: key}
}

// grantTo seals one hop from this fork root, over the subject it was itself
// granted authority over — a hop that re-subjected would be delegating
// something it was never given.
func (f *forkRoot) grantTo(t *testing.T, audienceDID, subjectDID, command string) []byte {
	t.Helper()
	exp := time.Now().Add(24 * time.Hour).Unix()
	raw, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   f.genesis.DID,
		Audience: audienceDID,
		Subject:  subjectDID,
		Command:  command,
		Nonce:    []byte(command + audienceDID),
		Expires:  &exp,
	}, scid.LocalSigner(f.key))
	require.NoError(t, err)
	return raw
}

// A fork does not ask its consumers to pin anything new. The parent chain's
// root grants the fork's root, the fork's root grants its publishers, and a
// consumer that already trusts the parent accepts the fork's manifests by
// walking the two hops it was handed.
func TestForkTrust_InheritedFromTheParentRoot(t *testing.T) {
	fork := newForkRoot(t)
	peer := newPeerIdentity(t)

	te := newTrustEnv(t, nil)
	parent := te.harness

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{
			parent.grantTo(t, fork.genesis.DID, snapshotauth.CommandSnapshot),
			fork.grantTo(t, peer.genesis.DID, parent.genesis.DID, snapshotauth.CommandSnapshot),
		},
		Logs: [][]byte{peer.logBytes, logBytesOf(t, fork.genesis), logBytesOf(t, parent.genesis)},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "forkchild", bundle)
	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a fork publisher granted by the parent's root is accepted")
}

// A fork root the parent never granted reaches nothing, however well its own
// publishers are credentialed — which is what stops anyone declaring a fork
// of a chain they have no authority over.
func TestForkTrust_UngrantedForkRootReachesNothing(t *testing.T) {
	fork := newForkRoot(t)
	peer := newPeerIdentity(t)

	te := newTrustEnv(t, nil)
	parent := te.harness

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{
			fork.grantTo(t, peer.genesis.DID, fork.genesis.DID, snapshotauth.CommandSnapshot),
		},
		Logs: [][]byte{peer.logBytes, logBytesOf(t, fork.genesis), logBytesOf(t, parent.genesis)},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "forkungranted", bundle)
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a fork cannot credential itself into a parent's trust")
}

// Authority narrows along the chain: a fork granted only the right to supply content
// cannot turn round and let its publishers advertise.
func TestForkTrust_ForkCannotWidenWhatItWasGranted(t *testing.T) {
	fork := newForkRoot(t)
	peer := newPeerIdentity(t)

	te := newTrustEnv(t, nil)
	parent := te.harness

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{
			parent.grantTo(t, fork.genesis.DID, snapshotauth.CommandActivateSnapshot),
			fork.grantTo(t, peer.genesis.DID, parent.genesis.DID, snapshotauth.CommandSnapshot),
		},
		Logs: [][]byte{peer.logBytes, logBytesOf(t, fork.genesis), logBytesOf(t, parent.genesis)},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "forkwiden", bundle)
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a fork may pass on only what it was given")
}

// The vote is counted under the principal the parent root named — the fork's
// root — so a fork running many publishers is one voice in the parent's
// quorum, not many.
func TestForkTrust_WholeForkVotesAsOnePrincipal(t *testing.T) {
	fork := newForkRoot(t)
	te := newTrustEnv(t, nil)
	parent := te.harness

	var issuers [][]byte
	var mu sync.Mutex
	te.p.SetCanonicalValidator(func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		mu.Lock()
		issuers = append(issuers, issuer)
		mu.Unlock()
		return adv
	})

	for i, tag := range []string{"forkvoteA", "forkvoteB"} {
		peer := newPeerIdentity(t)
		bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
			Delegations: [][]byte{
				parent.grantTo(t, fork.genesis.DID, snapshotauth.CommandSnapshot),
				fork.grantTo(t, peer.genesis.DID, parent.genesis.DID, snapshotauth.CommandSnapshot),
			},
			Logs: [][]byte{peer.logBytes, logBytesOf(t, fork.genesis), logBytesOf(t, parent.genesis)},
		})
		require.NoError(t, err)

		v2Hash := te.seed(t, peer, tag, bundle)
		te.connect(t, peer, v2Hash)
		want := i + 1
		waitFor(t, func() bool { return te.receivedCount() == want },
			2*time.Second, "both fork publishers are accepted")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, issuers, 2)
	require.Equal(t, []byte(fork.genesis.DID), issuers[0])
	require.Equal(t, issuers[0], issuers[1],
		"two publishers under one fork root are one voter in the parent's quorum")
}

// forkChainRoot is a fork's root identity: a chain genesis that records where
// it left its parent, which is what places it in the tree.
func forkChainRoot(t *testing.T, parentSCID string, at uint64) (*scid.Genesis, *ecdsa.PrivateKey) {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain: scid.ChainRef{
			Name:        "hoodi-fork",
			GenesisHash: common.HexToHash("0xf0f0"),
			ForkedFrom: &scid.ForkRef{
				SCID: parentSCID, AtBlock: at, ParentHash: common.HexToHash("0xabcd"),
			},
		},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	return g, cur
}

func forkBundle(t *testing.T, parent *trustHarness, fork *forkRoot, peer *peerIdentity) []byte {
	t.Helper()
	raw, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{
			parent.grantTo(t, fork.genesis.DID, snapshotauth.CommandSnapshot),
			fork.grantTo(t, peer.genesis.DID, parent.genesis.DID, snapshotauth.CommandSnapshot),
		},
		Logs: [][]byte{peer.logBytes, logBytesOf(t, fork.genesis), logBytesOf(t, parent.genesis)},
	})
	require.NoError(t, err)
	return raw
}

// The archive's range and the granted range are the same range. A fork whose
// identity was created at one block cannot publish an archive that cuts at
// another, even holding a grant its parent really issued.
func TestForkTrust_CutMustMatchTheIdentitysEdge(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) { c.CutBlock = 900 })
	parent := te.harness

	g, key := forkChainRoot(t, parent.genesis.SCID, 1500)
	fork := &forkRoot{genesis: g, key: key}
	peer := newPeerIdentity(t)

	v2Hash := te.seed(t, peer, "cutmismatch", forkBundle(t, parent, fork, peer))
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a fork created at 1500 may not serve an archive that cuts at 900")
}

func TestForkTrust_CutMatchingTheEdgeIsAccepted(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) { c.CutBlock = 900 })
	parent := te.harness

	g, key := forkChainRoot(t, parent.genesis.SCID, 900)
	fork := &forkRoot{genesis: g, key: key}
	peer := newPeerIdentity(t)

	v2Hash := te.seed(t, peer, "cutmatch", forkBundle(t, parent, fork, peer))
	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "the identity's edge and the archive's cut agree")
}

// A fork must name as its parent the chain that granted it. Otherwise a fork
// vouched for by one chain can claim descent from another, and the edge is
// what places every file it serves in the tree.
//
// The cut matches here, so only the parent claim can refuse it.
func TestForkTrust_ForkMustNameTheParentThatGrantedIt(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) { c.CutBlock = 1500 })
	parent := te.harness
	impostorParent := newForkRoot(t)

	g, key := forkChainRoot(t, impostorParent.genesis.SCID, 1500)
	fork := &forkRoot{genesis: g, key: key}
	peer := newPeerIdentity(t)

	v2Hash := te.seed(t, peer, "wrongparent", forkBundle(t, parent, fork, peer))
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a fork granted by one chain may not claim descent from another")
}

// The same shape, granted and declared consistently, is accepted — so the
// check above refuses the lie and not the lineage.
func TestForkTrust_ForkNamingItsGranterIsAccepted(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) { c.CutBlock = 1500 })
	parent := te.harness

	g, key := forkChainRoot(t, parent.genesis.SCID, 1500)
	fork := &forkRoot{genesis: g, key: key}
	peer := newPeerIdentity(t)

	v2Hash := te.seed(t, peer, "rightparent", forkBundle(t, parent, fork, peer))
	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a fork naming the parent that granted it is accepted")
}
