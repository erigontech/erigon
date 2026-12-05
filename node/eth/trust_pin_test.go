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
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func devRoots(t *testing.T) []snapshotauth.TrustRoot {
	roots, err := snapshotauth.ParseTrustRoots(snapshotauth.DevRootSpec)
	require.NoError(t, err)
	return roots
}

func storedPin(t *testing.T, tx kv.Tx) string {
	v, err := tx.GetOne(kv.DatabaseInfo, kvcfg.SnapTrustPin)
	require.NoError(t, err)
	return string(v)
}

func frozenKeySCID(t *testing.T, secret []byte) string {
	key, err := crypto.ToECDSA(secret)
	require.NoError(t, err)
	g, err := scid.FrozenKey(crypto.CompressPubkey(&key.PublicKey))
	require.NoError(t, err)
	return g.SCID
}

func TestPinTrustRoots_AFreshDatadirIsPinnedToTheConfiguredRoots(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	roots := devRoots(t)

	require.NoError(t, pinTrustRoots(tx, roots))
	require.Equal(t, snapshotauth.TrustRootPin(roots), storedPin(t, tx))
	require.NoError(t, pinTrustRoots(tx, roots))
}

func TestPinTrustRoots_ADatadirPinnedToTheClassicalDevRootOpensAndIsRepinned(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	roots := devRoots(t)
	secret := sha256.Sum256([]byte(snapshotauth.DevSecretPhrase))
	classical := frozenKeySCID(t, secret[:])
	require.NoError(t, tx.Put(kv.DatabaseInfo, kvcfg.SnapTrustPin, []byte(classical)))

	require.NoError(t, pinTrustRoots(tx, roots))
	require.Equal(t, snapshotauth.TrustRootPin(roots), storedPin(t, tx))
}

// A datadir created under a bare-key root has no identity that "dev" or any
// SCID can name, so it must be reset rather than silently re-pinned.
func TestPinTrustRoots_ADatadirPinnedToABareKeyRootIsRefused(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)
	secret := sha256.Sum256([]byte("an operator's old publisher key"))
	keyRoot := frozenKeySCID(t, secret[:])
	require.NoError(t, tx.Put(kv.DatabaseInfo, kvcfg.SnapTrustPin, []byte(keyRoot)))

	err := pinTrustRoots(tx, devRoots(t))
	require.ErrorContains(t, err, "reset the datadir")
	require.Equal(t, keyRoot, storedPin(t, tx))
}
