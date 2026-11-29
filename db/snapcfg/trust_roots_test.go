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

package snapcfg

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestResolveTrustRoots(t *testing.T) {
	// An operator's override wins over whatever the binary ships.
	spec, unauthenticated, err := ResolveTrustRoots(networkname.Hoodi, "  02aabb  ")
	require.NoError(t, err)
	require.False(t, unauthenticated)
	require.Equal(t, "02aabb", spec)

	// The chain's embedded root is the default.
	EmbeddedTrustRoots["unit-test-rooted-chain"] = "did:key:zRoot"
	t.Cleanup(func() { delete(EmbeddedTrustRoots, "unit-test-rooted-chain") })
	spec, unauthenticated, err = ResolveTrustRoots("unit-test-rooted-chain", "")
	require.NoError(t, err)
	require.False(t, unauthenticated)
	require.Equal(t, "did:key:zRoot", spec)

	// "any" is an explicit opt-out, not a missing value.
	spec, unauthenticated, err = ResolveTrustRoots(networkname.Hoodi, "ANY")
	require.NoError(t, err)
	require.True(t, unauthenticated)
	require.Empty(t, spec)

	// Nothing shipped and nothing passed is a configuration error: without a
	// root no credential verifies, so no entry is ever promoted.
	_, _, err = ResolveTrustRoots(networkname.Hoodi, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "snapshot.trust-roots")
}
