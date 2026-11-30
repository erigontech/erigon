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
	"path/filepath"
	"testing"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func TestEnsureNodeIdentity_StableAcrossRestarts(t *testing.T) {
	datadir, backup := t.TempDir(), t.TempDir()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	first, err := EnsureNodeIdentity(t.Context(), datadir, backup, key, log.Root())
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Equal(t, scid.DIDPrefix+first.SCID, first.DID)

	second, err := EnsureNodeIdentity(t.Context(), datadir, backup, key, log.Root())
	require.NoError(t, err)
	require.Equal(t, first.SCID, second.SCID)
}

// The identity names the devp2p key as a binding, never as an authority.
func TestEnsureNodeIdentity_BindsTheNodeKey(t *testing.T) {
	datadir, backup := t.TempDir(), t.TempDir()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	pub := crypto.CompressPubkey(&key.PublicKey)

	id, err := EnsureNodeIdentity(t.Context(), datadir, backup, key, log.Root())
	require.NoError(t, err)

	require.Equal(t, [][]byte{pub}, scid.BindingOf(id.State),
		"the ENR key is bound, not made an authority")
	require.NotEqual(t, [][]byte{pub}, id.State.Authorities,
		"a stolen node key must not be able to rewrite the identity")
}

// The whole point of the backup: the datadir is disposable.
func TestEnsureNodeIdentity_SurvivesADatadirWipe(t *testing.T) {
	datadir, backup := t.TempDir(), t.TempDir()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	first, err := EnsureNodeIdentity(t.Context(), datadir, backup, key, log.Root())
	require.NoError(t, err)

	require.NoError(t, dir.RemoveAll(filepath.Join(datadir, DefaultNodeIdentityFileName)))
	require.NoError(t, dir.RemoveAll(filepath.Join(datadir, DefaultAuthoritySeedFileName)))

	restored, err := EnsureNodeIdentity(t.Context(), datadir, backup, key, log.Root())
	require.NoError(t, err)
	require.Equal(t, first.SCID, restored.SCID)
}

// Without a backup the identity is exactly as disposable as the datadir,
// which is a choice an operator may make but must not crash on.
func TestEnsureNodeIdentity_NoBackupConfigured(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	id, err := EnsureNodeIdentity(t.Context(), t.TempDir(), "", key, log.Root())
	require.NoError(t, err)
	require.NotEmpty(t, id.SCID)
}

func TestEnsureNodeIdentity_NoNodeKeyMeansNoIdentity(t *testing.T) {
	id, err := EnsureNodeIdentity(t.Context(), t.TempDir(), "", nil, log.Root())
	require.NoError(t, err)
	require.Nil(t, id, "nothing to bind, so there is no node identity to mint")
}

func TestENRLocator_RendersTheIdentity(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	id, err := EnsureNodeIdentity(t.Context(), t.TempDir(), "", key, log.Root())
	require.NoError(t, err)

	got, ok := ENRLocator(id)
	require.True(t, ok)

	raw, err := base58.Decode(id.SCID)
	require.NoError(t, err)
	require.Equal(t, raw, got[:], "the record carries the digest, not its spelling")
}

// A node with no identity advertises no locator rather than an all-zero one,
// which would read as a real identity nobody can resolve.
func TestENRLocator_NoIdentityAdvertisesNothing(t *testing.T) {
	_, ok := ENRLocator(nil)
	require.False(t, ok)
}
