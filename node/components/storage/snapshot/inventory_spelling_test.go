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

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// One physical file is one entry whichever spelling reaches AddFile first.
// The disk scan registers layout paths and the retire wire registers bare
// basenames, so an inventory that keys on the exact string advertises the
// file twice and answers "not indexed" for half the questions asked about it.
func TestAddFileIsOneEntryPerFileNotPerSpelling(t *testing.T) {
	const (
		layout = "domain/v2.0-commitment.0-256.bt"
		bare   = "v2.0-commitment.0-256.bt"
	)

	for _, tc := range []struct {
		name  string
		order []string
	}{
		{"layout then bare", []string{layout, bare}},
		{"bare then layout", []string{bare, layout}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := NewInventory()
			for _, name := range tc.order {
				require.NoError(t, inv.AddFile(&FileEntry{Name: name, Local: true}))
			}
			require.Len(t, inv.AllDomainFiles(DomainCommitment), 1)
		})
	}
}

// The phase-1 gate asks the inventory whether a named file is Indexed, using
// the spelling the manifest carried. The lifecycle advanced it under the
// spelling the disk scan found. Both questions are about the same file.
func TestLifecycleStateIgnoresSpelling(t *testing.T) {
	const (
		layout = "domain/v2.0-commitment.0-256.bt"
		bare   = "v2.0-commitment.0-256.bt"
	)

	for _, tc := range []struct {
		name      string
		added     string
		asked     string
		advanceBy string
	}{
		{"advanced by layout, asked by bare", layout, bare, layout},
		{"advanced by bare, asked by layout", bare, layout, bare},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := NewInventory()
			require.NoError(t, inv.AddFile(&FileEntry{Name: tc.added, Local: true}))
			require.True(t, inv.AdvanceTo(tc.advanceBy, LifecycleIndexed))

			state, ok := inv.LifecycleState(tc.asked)
			require.True(t, ok, "file is unknown under the spelling the caller holds")
			require.Equal(t, LifecycleIndexed, state)

			e, ok := inv.GetByName(tc.asked)
			require.True(t, ok)
			require.Equal(t, LifecycleIndexed, e.State)
		})
	}
}
