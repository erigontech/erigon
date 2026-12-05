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

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func TestForkSwarmRoots_ARootChainKeepsItsConfiguredRoots(t *testing.T) {
	configured := []string{"did:scid:vh:1:parent"}
	got, err := forkSwarmRoots(&chain.Config{}, configured)
	require.NoError(t, err)
	require.Equal(t, configured, got)
}

// A grant from the parent's root makes a peer a member of the parent's swarm,
// not of every fork cut from it.
func TestForkSwarmRoots_AForkAdmitsOnlyThroughItsOwnRoot(t *testing.T) {
	forkRoot := rootDIDFor(t, "fork root")
	got, err := forkSwarmRoots(&chain.Config{Parent: "hoodi", ForkRoot: forkRoot},
		[]string{forkRoot, rootDIDFor(t, "parent root")})
	require.NoError(t, err)
	require.Equal(t, []string{forkRoot}, got)
}

func TestForkSwarmRoots_AForkWithoutARootOfItsOwnIsRefused(t *testing.T) {
	_, err := forkSwarmRoots(&chain.Config{Parent: "hoodi"}, []string{rootDIDFor(t, "parent root")})
	require.ErrorContains(t, err, "forkRoot")
}

// Anyone can sign as the development root, so a fork rooted there is private
// in name only.
func TestForkSwarmRoots_AForkRootedAtTheDevelopmentIdentityIsRefused(t *testing.T) {
	dev, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	_, err = forkSwarmRoots(&chain.Config{Parent: "hoodi", ForkRoot: scid.DIDPrefix + dev.SCID}, nil)
	require.ErrorContains(t, err, "development")
	_, err = forkSwarmRoots(&chain.Config{Parent: "hoodi", ForkRoot: snapshotauth.DevRootSpec}, nil)
	require.ErrorContains(t, err, "development")
}

func rootDIDFor(t *testing.T, label string) string {
	t.Helper()
	return scid.DIDPrefix + frozenKeySCID(t, sha256Of(label))
}

func sha256Of(s string) []byte {
	h := sha256.Sum256([]byte(s))
	return h[:]
}
