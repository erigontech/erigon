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
	"fmt"
	"strings"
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

// operatorLogs stands in for --snapshot.identity-logs: the logs of the roots
// operatorRoots names, keyed by SCID.
var operatorLogs = map[string][]map[string]any{}

func resolveOperatorLog(id string) ([]map[string]any, error) {
	if entries, ok := operatorLogs[id]; ok {
		return entries, nil
	}
	return nil, fmt.Errorf("no log for %s", id)
}

// operatorRoots names each key's identity the way an operator configures a
// root: by its did:scid, with the log supplied out of band.
func operatorRoots(t *testing.T, keys ...*ecdsa.PrivateKey) []snapshotauth.TrustRoot {
	t.Helper()
	dids := make([]string, len(keys))
	for i, k := range keys {
		g, err := scid.FrozenKey(compressedPub(k))
		require.NoError(t, err)
		operatorLogs[g.SCID] = []map[string]any{g.Doc}
		dids[i] = g.DID
	}
	roots, err := snapshotauth.ParseTrustRoots(strings.Join(dids, ","))
	require.NoError(t, err)
	return roots
}

var transitionNow = time.Unix(1700000500, 0).UTC()

// The happy path: a bundle issued by an identity the node trusts, conferring
// the authority to move onto this chain.
func TestVerifyForkTransition_RootIssuedAccepted(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.NoError(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, root), resolveOperatorLog, transitionNow))
}

func TestVerifyForkTransition_EmptyUCANRejected(t *testing.T) {
	root := mustKey(t)
	require.Error(t, verifyForkTransition("hoodi-fork", "   ", operatorRoots(t, root), resolveOperatorLog, transitionNow))
}

// Nothing to check it against is a refusal, never a pass.
func TestVerifyForkTransition_EmptyTrustRootsRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, nil, resolveOperatorLog, transitionNow))
}

func TestVerifyForkTransition_AnotherRootRejected(t *testing.T) {
	stranger, configured := mustKey(t), mustKey(t)
	bundle := mintTransition(t, stranger, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, configured), resolveOperatorLog, transitionNow))
}

// The command names the chain, so a grant minted for one fork cannot move a
// node onto another.
func TestVerifyForkTransition_WrongTargetChainRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("other-fork", bundle, operatorRoots(t, root), resolveOperatorLog, transitionNow))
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
		base64.StdEncoding.EncodeToString(raw), operatorRoots(t, root), resolveOperatorLog, transitionNow))
}

func TestVerifyForkTransition_ExpiredRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, operatorRoots(t, root),
		resolveOperatorLog, transitionNow.Add(2*time.Hour)))
}

func TestVerifyForkTransition_MalformedBase64Rejected(t *testing.T) {
	root := mustKey(t)
	require.Error(t, verifyForkTransition("hoodi-fork", "not!base64", operatorRoots(t, root), resolveOperatorLog, transitionNow))
}

func TestVerifyForkTransition_EmptyTargetChainRejected(t *testing.T) {
	root := mustKey(t)
	bundle := mintTransition(t, root, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("  ", bundle, operatorRoots(t, root), resolveOperatorLog, transitionNow))
}

// A node roots at both its own trust-root key and dev (what the fork
// launchers pass). A transition minted under the key must still be accepted
// with dev alongside it — adding a root for publishing must not disturb the
// one that authorises transitions.
func TestVerifyForkTransition_AcceptedAlongsideTheDevRoot(t *testing.T) {
	key := mustKey(t)
	bundle := mintTransition(t, key, "hoodi-fork", transitionNow.Add(time.Hour))

	devRoot, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	roots := append(operatorRoots(t, key), devRoot)

	require.NoError(t, verifyForkTransition("hoodi-fork", bundle, roots, resolveOperatorLog, transitionNow))
}

// Configuring dev is configuring a root whose key is published, and that cuts
// both ways: a transition minted under the dev key moves the node. This is
// what makes dev a test-swarm root and never a production one, and it is
// pinned here so nobody adds it to a real node's roots by accident.
func TestVerifyForkTransition_DevRootAuthorisesAnyoneHoldingItsKey(t *testing.T) {
	key := mustKey(t)
	devRoot, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	roots := append(operatorRoots(t, key), devRoot)

	// The dev key is sha256 of a published phrase; anyone can derive it.
	dev := snapshotauth.DevGrantor()
	require.NotNil(t, dev)
	raw, err := snapshotauth.MintForkTransition(context.Background(), dev.Log, dev.Signer,
		"hoodi-fork", transitionNow.Add(time.Hour))
	require.NoError(t, err)

	require.NoError(t, verifyForkTransition("hoodi-fork",
		base64.StdEncoding.EncodeToString(raw), roots, resolveOperatorLog, transitionNow),
		"dev's key is published, so holding it is enough — that is the whole trade")
}

// A key nobody configured still cannot move the node, dev present or not.
func TestVerifyForkTransition_UnconfiguredKeyRejectedWithDevPresent(t *testing.T) {
	key := mustKey(t)
	devRoot, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	roots := append(operatorRoots(t, key), devRoot)

	rogue := mustKey(t)
	bundle := mintTransition(t, rogue, "hoodi-fork", transitionNow.Add(time.Hour))
	require.Error(t, verifyForkTransition("hoodi-fork", bundle, roots, resolveOperatorLog, transitionNow))
}
