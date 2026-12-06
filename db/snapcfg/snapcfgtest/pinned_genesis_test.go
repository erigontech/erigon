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

// A package of its own so it can link db/snaptype2, whose init registers the
// types the preverified filter keys on. db/snapcfg's own test binary registers
// a stand-in for one of them, so the two cannot share a binary.
package snapcfgtest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
	_ "github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestEnsurePinnedGenesis(t *testing.T) {
	chain := networkname.Hoodi
	t.Cleanup(func() { _ = snapcfg.SetToml(chain, nil, false) })

	require.NoError(t, snapcfg.SetToml(chain, []byte(`
"v1.0-000000-000500-headers.seg" = "aa"
"v1.0-000500-001000-headers.seg" = "bb"
`), false))
	first := snapcfg.PreverifiedItems{
		{Name: "v1.0-000000-000500-headers.seg", Hash: "aa"},
		{Name: "v1.0-000500-001000-headers.seg", Hash: "bb"},
	}

	dir := t.TempDir()
	got, err := snapcfg.EnsurePinnedGenesis(dir, chain)
	require.NoError(t, err)
	require.Equal(t, first, got)

	onDisk, present, err := snapcfg.LoadPinnedGenesis(dir)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, first, onDisk)

	// The pin does not follow the preverified set as it grows.
	require.NoError(t, snapcfg.SetToml(chain, []byte(`
"v1.0-000000-000500-headers.seg" = "aa"
"v1.0-000500-001000-headers.seg" = "bb"
"v1.0-001000-001500-headers.seg" = "cc"
`), false))

	got, err = snapcfg.EnsurePinnedGenesis(dir, chain)
	require.NoError(t, err)
	require.Equal(t, first, got)
}

func TestEnsurePinnedGenesis_RefusesWithoutPreverified(t *testing.T) {
	dir := t.TempDir()
	_, err := snapcfg.EnsurePinnedGenesis(dir, "unit-test-chain-with-no-preverified")
	require.Error(t, err)

	_, present, lerr := snapcfg.LoadPinnedGenesis(dir)
	require.NoError(t, lerr)
	require.False(t, present)
}

// In transition the release's preverified set stands in for the root, so the
// pin follows the set a newer release ships.
func TestPinnedGenesisInTransitionFollowsTheShippedSet(t *testing.T) {
	chain := networkname.Hoodi
	t.Cleanup(func() { _ = snapcfg.SetToml(chain, nil, false) })
	dir := t.TempDir()

	require.NoError(t, snapcfg.SetToml(chain, []byte(`"v1.0-000000-000500-headers.seg" = "aa"`), false))
	_, err := snapcfg.PinnedGenesisFor(dir, chain, snapcfg.TrustPostureAuto)
	require.NoError(t, err)

	require.NoError(t, snapcfg.SetToml(chain, []byte(`
"v1.0-000000-000500-headers.seg" = "aa"
"v1.0-000500-001000-headers.seg" = "bb"
`), false))
	shipped := snapcfg.PreverifiedItems{
		{Name: "v1.0-000000-000500-headers.seg", Hash: "aa"},
		{Name: "v1.0-000500-001000-headers.seg", Hash: "bb"},
	}
	got, err := snapcfg.PinnedGenesisFor(dir, chain, snapcfg.TrustPostureAuto)
	require.NoError(t, err)
	require.Equal(t, shipped, got)
	onDisk, _, err := snapcfg.LoadPinnedGenesis(dir)
	require.NoError(t, err)
	require.Equal(t, shipped, onDisk, "a restart under an older binary must not see the older pin")
}

func TestPinnedGenesisStrictKeepsTheFirstPin(t *testing.T) {
	chain := networkname.Hoodi
	t.Cleanup(func() { _ = snapcfg.SetToml(chain, nil, false) })
	dir := t.TempDir()

	require.NoError(t, snapcfg.SetToml(chain, []byte(`"v1.0-000000-000500-headers.seg" = "aa"`), false))
	first, err := snapcfg.PinnedGenesisFor(dir, chain, snapcfg.TrustPostureStrict)
	require.NoError(t, err)
	require.NoError(t, snapcfg.SetToml(chain, []byte(`
"v1.0-000000-000500-headers.seg" = "aa"
"v1.0-000500-001000-headers.seg" = "bb"
`), false))
	got, err := snapcfg.PinnedGenesisFor(dir, chain, snapcfg.TrustPostureStrict)
	require.NoError(t, err)
	require.Equal(t, first, got)
}
