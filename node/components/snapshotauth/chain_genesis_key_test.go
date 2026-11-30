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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChainGenesisKey_SameChainKeepsTheSameKey(t *testing.T) {
	dir := t.TempDir()

	first, created, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.NoError(t, err)
	require.True(t, created, "the first call mints")

	second, created, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.NoError(t, err)
	require.False(t, created, "the second call loads")

	require.Equal(t, first.D, second.D,
		"a chain's genesis key is its identity; re-minting it would change the chain's DID")
}

func TestChainGenesisKey_ChainsDoNotShareAKey(t *testing.T) {
	dir := t.TempDir()

	hoodi, _, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.NoError(t, err)
	mainnet, _, err := LoadOrCreateChainGenesisKey(dir, "mainnet")
	require.NoError(t, err)

	require.NotEqual(t, hoodi.D, mainnet.D,
		"one key across chains would let a document for one be presented as another's")
}

func TestChainGenesisKey_IsNotReadableByOthers(t *testing.T) {
	dir := t.TempDir()

	_, _, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.NoError(t, err)

	info, err := os.Stat(ChainGenesisKeyPath(dir, "hoodi"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

// An unreadable key must not be treated as an absent one. Regenerating over
// damage would mint a new identity and discard every delegation issued under
// the old one, silently.
func TestChainGenesisKey_DamagedKeyIsAnErrorNotAFreshMint(t *testing.T) {
	dir := t.TempDir()

	original, _, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.NoError(t, err)

	path := ChainGenesisKeyPath(dir, "hoodi")
	require.NoError(t, os.WriteFile(path, []byte("not a key\n"), 0o600))

	_, created, err := LoadOrCreateChainGenesisKey(dir, "hoodi")
	require.Error(t, err)
	require.False(t, created)

	onDisk, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	require.Equal(t, "not a key\n", string(onDisk),
		"the damaged file is left alone for a human to look at")
	require.NotNil(t, original)
}

func TestChainGenesisKey_PathIsUnderTheGivenDirectory(t *testing.T) {
	dir := t.TempDir()
	require.Equal(t, filepath.Join(dir, "chain-genesis-hoodi.hex"), ChainGenesisKeyPath(dir, "hoodi"))
}
