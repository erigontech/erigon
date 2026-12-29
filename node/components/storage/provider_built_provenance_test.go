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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// A name the inventory has never heard of reached a visible path by this node's
// own build: a download would have recorded itself on the way in. Leaving the
// entry unclaimed makes "we made these bytes" indistinguishable from "a peer
// sent them", which is the question the download path has to answer before it
// may discard anything.
func TestLocallyBuiltFileIsRecordedAsBuilt(t *testing.T) {
	inv := snapshot.NewInventory()
	p := &Provider{builder: inv.IssueActor(snapshot.Builder, "test")}

	entry := p.builtFileEntry("v1.1-004296-004297-headers.seg")

	require.True(t, entry.ProducedBy.Built(), "a file this node built must say so")
	require.True(t, entry.Advertisable)
	require.True(t, entry.Local)
	require.EqualValues(t, 4296000, entry.FromBlock)
	require.EqualValues(t, 4297000, entry.ToBlock)
}

// An unissued identity reads as the builder, so a provider that never took one
// must leave the claim empty rather than assert a false one.
func TestUnissuedBuilderClaimsNothing(t *testing.T) {
	p := &Provider{}

	entry := p.builtFileEntry("v1.1-004296-004297-headers.seg")

	require.False(t, entry.ProducedBy.Built())
}
