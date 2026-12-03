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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func acceptOnlyHybrid(t *testing.T) {
	t.Helper()
	scid.AcceptOnly(scid.Hybrid)
	t.Cleanup(func() { scid.AcceptOnly() })
}

func TestDevRoot_IsPostQuantum(t *testing.T) {
	acceptOnlyHybrid(t)
	root, err := DevRoot()
	require.NoError(t, err)
	grantor := DevGrantor()
	require.NotNil(t, grantor)
	require.Equal(t, scid.DIDPrefix+root.SCID, grantor.DID)
	require.Len(t, grantor.Signer.PublicKey(), scid.Hybrid.PublicKeySize())
}

func TestDevRoot_GrantsAreAcceptedUnderThePostQuantumPolicy(t *testing.T) {
	acceptOnlyHybrid(t)
	dir := t.TempDir()
	nodeKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	id, _, err := EnsureNodeIdentity(t.Context(), dir, "", nodeKey, scid.Hybrid, log.Root())
	require.NoError(t, err)
	dev, err := DevRoot()
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots([]TrustRoot{dev}, nil)
	require.NoError(t, err)

	raw, err := (&BundleSource{
		Identity: id, Grantor: DevGrantor(), Grants: []GrantSpec{{Command: CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)
	b, err := ParseBundle(raw)
	require.NoError(t, err)
	verifier := NewVerifier(resolved)
	resolve, err := b.Resolver(verifier.RootLogs())
	require.NoError(t, err)

	_, err = AcceptBundle(b.Delegations, verifier.RootDIDs(), id.DID, CommandAdvertise, time.Now(), resolve, nil)
	require.NoError(t, err)
}

func TestFrozenRoot_IsPostQuantumAndStable(t *testing.T) {
	acceptOnlyHybrid(t)
	seed := bytes.Repeat([]byte{9}, scid.MinSeedLen)
	rootLog, signer, err := FrozenRoot(seed)
	require.NoError(t, err)
	state, err := scid.VerifyLog(rootLog)
	require.NoError(t, err)
	require.Len(t, signer.PublicKey(), scid.Hybrid.PublicKeySize())

	again, _, err := FrozenRoot(seed)
	require.NoError(t, err)
	againState, err := scid.VerifyLog(again)
	require.NoError(t, err)
	require.Equal(t, state.SCID, againState.SCID)
}

// A node's own log in a suite its chain no longer accepts cannot verify, and
// nothing granted to it can either, so it is kept aside rather than lost and
// the node mints a post-quantum identity in its place.
func TestNodeIdentity_ALogInAnUnacceptedSuiteIsSetAsideAndReminted(t *testing.T) {
	s := storeIn(t)
	at := time.Unix(1764500000, 0).UTC()
	old, err := s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11), Suite: scid.Secp256k1}, nodeKeySet(), at)
	require.NoError(t, err)
	oldBytes, err := os.ReadFile(s.Path)
	require.NoError(t, err)

	acceptOnlyHybrid(t)
	fresh, err := s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11), Suite: scid.Hybrid}, nodeKeySet(), at)
	require.NoError(t, err)
	require.NotEqual(t, old.SCID, fresh.SCID)

	kept, err := os.ReadFile(s.Path + SupersededSuffix)
	require.NoError(t, err)
	require.Equal(t, oldBytes, kept)
	backup, err := readLog(s.BackupPath)
	require.NoError(t, err)
	require.Equal(t, fresh.SCID, backup.SCID)
}

func TestTrustRootPin_ADatadirPinnedToTheClassicalDevRootStillOpens(t *testing.T) {
	secret := sha256.Sum256([]byte(DevSecretPhrase))
	key, err := crypto.ToECDSA(secret[:])
	require.NoError(t, err)
	classical, err := scid.FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	require.NoError(t, err)
	require.Equal(t, classicalDevSCID, classical.SCID)

	roots, err := ParseTrustRoots(DevRootSpec)
	require.NoError(t, err)
	require.True(t, TrustRootPinMatches([]byte(classicalDevSCID), DevRootSpec, roots))
	require.False(t, TrustRootPinMatches([]byte(classicalDevSCID), "", nil))
}

func TestParseTrustRoots_AHexPostQuantumKeyIsAFrozenRoot(t *testing.T) {
	acceptOnlyHybrid(t)
	rootLog, signer, err := FrozenRoot(seedOf(0x24))
	require.NoError(t, err)
	state, err := scid.VerifyLog(rootLog)
	require.NoError(t, err)

	roots, err := ParseTrustRoots(hex.EncodeToString(signer.PublicKey()))
	require.NoError(t, err)
	require.Len(t, roots, 1)
	require.Equal(t, state.SCID, roots[0].SCID)
}
