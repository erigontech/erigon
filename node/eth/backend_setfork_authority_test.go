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

package eth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/base64"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func mustKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return k
}

func compressedPub(k *ecdsa.PrivateKey) []byte {
	return elliptic.MarshalCompressed(k.PublicKey.Curve, k.PublicKey.X, k.PublicKey.Y)
}

// frozenLog is the log of the identity a bare key amounts to — what
// configuring a key as a trust root has always meant.
func frozenLog(t *testing.T, k *ecdsa.PrivateKey) []map[string]any {
	t.Helper()
	g, err := scid.FrozenKey(compressedPub(k))
	require.NoError(t, err)
	return []map[string]any{g.Doc}
}

func mintTransition(t *testing.T, key *ecdsa.PrivateKey, targetChain string, expires time.Time) string {
	t.Helper()
	raw, err := snapshotauth.MintForkTransition(context.Background(), frozenLog(t, key),
		scid.LocalSigner(key), targetChain, expires)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(raw)
}

func operatorRoots(t *testing.T, keys ...*ecdsa.PrivateKey) []snapshotauth.TrustRoot {
	t.Helper()
	out := make([]snapshotauth.TrustRoot, len(keys))
	for i, k := range keys {
		r, err := snapshotauth.TrustRootForKey(compressedPub(k))
		require.NoError(t, err)
		out[i] = r
	}
	return out
}

var transitionNow = time.Unix(1700000500, 0).UTC()

// The happy path: a bundle issued by an identity the node trusts, conferring
// the authority to move onto this chain.
func TestVerifyForkTransition_RootIssuedAccepted(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.NoError(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, root), transitionNow))
}

func TestVerifyForkTransition_EmptyUCANRejected(t *testing.T) {
	root := mustKey(t)
	require.Error(t, verifyForkTransition("hoodi-fork", "   ", operatorRoots(t, root), transitionNow))
}

// Nothing to check it against is a refusal, never a pass.
func TestVerifyForkTransition_EmptyTrustRootsRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, nil, transitionNow))
}

func TestVerifyForkTransition_AnotherRootRejected(t *testing.T) {
	stranger, configured := mustKey(t), mustKey(t)
	bundle := mintTransition(t, stranger, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, configured), transitionNow))
}

// The command names the chain, so a grant minted for one fork cannot move a
// node onto another.
func TestVerifyForkTransition_WrongTargetChainRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("other-fork", bundle, operatorRoots(t, root), transitionNow))
}

// A transition is addressed to the root itself. One addressed to anybody else
// is somebody else's authority, not this node's to act on.
func TestVerifyForkTransition_GrantToAnotherAudienceRejected(t *testing.T) {
	root := mustKey(t)
	rootLog := frozenLog(t, root)
	state, err := scid.VerifyLog(rootLog)
	require.NoError(t, err)

	other, err := scid.FrozenKey(compressedPub(mustKey(t)))
	require.NoError(t, err)
	command, err := snapshotauth.ForkTransitionCommand("hoodi-fork")
	require.NoError(t, err)
	grant, err := snapshotauth.MintGrant(context.Background(), scid.DIDPrefix+state.SCID,
		other.DID, command, scid.LocalSigner(root), transitionNow.Add(time.Hour))
	require.NoError(t, err)

	logBytes, err := scid.MarshalLog(rootLog)
	require.NoError(t, err)
	raw, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{grant},
		Logs:        [][]byte{logBytes},
	})
	require.NoError(t, err)

	require.Error(t, verifyForkTransition("hoodi-fork",
		base64.StdEncoding.EncodeToString(raw), operatorRoots(t, root), transitionNow))
}

func TestVerifyForkTransition_ExpiredRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, root),
		transitionNow.Add(2*time.Hour)))
}

func TestVerifyForkTransition_MalformedBase64Rejected(t *testing.T) {
	root := mustKey(t)
	require.Error(t, verifyForkTransition("hoodi-fork", "not!base64", operatorRoots(t, root), transitionNow))
}

func TestVerifyForkTransition_EmptyTargetChainRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("  ", bundle, operatorRoots(t, root), transitionNow))
}
