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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

// spec:Lookup.the_unnarrowed_grant_confers_every_extension
// spec:Lookup.an_extension_grant_does_not_confer_the_core
// spec:Lookup.a_grant_of_one_extension_does_not_confer_another
//
// An extension is a narrowing of the one grant rather than a namespace beside
// it, so the direction the narrowing runs is what keeps a grant over one app's
// dataset from speaking for the chain.
func TestAnExtensionGrantNarrowsAndNeverWidens(t *testing.T) {
	t.Parallel()

	rcache := CommandAdvertiseNamespace("rcache")
	require.Equal(t, "/snapshot/advertise/rcache", rcache)
	require.Equal(t, "/snapshot/attest/rcache", CommandAttestNamespace("rcache"))

	require.True(t, ucan.CommandCovers(CommandAdvertise, rcache),
		"the unnarrowed grant confers every extension")
	require.False(t, ucan.CommandCovers(rcache, CommandAdvertise),
		"an extension grant must not confer the core")
	require.False(t, ucan.CommandCovers(rcache, CommandAdvertiseNamespace("logaddrs")),
		"one extension's grant says nothing about another's")

	// Segment-wise, not textual: a longer type token sharing a prefix is a
	// different type.
	require.False(t, ucan.CommandCovers(rcache, CommandAdvertiseNamespace("rcacheextra")))
}
