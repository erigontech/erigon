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

func TestAddFile_OnlyAProducingRoleMayClaimTheBytes(t *testing.T) {
	const name = "v1.1-000000-000500-headers.seg"

	for _, tc := range []struct {
		role    Actor
		claimed bool
	}{
		{Builder, true},
		{Downloader, true},
		{Merger, false},
		{Validator, false},
		{Sweep, false},
	} {
		t.Run(tc.role.String(), func(t *testing.T) {
			inv := NewInventory()
			err := inv.AddFile(&FileEntry{Name: name, ProducedBy: inv.IssueActor(tc.role, "test")})
			if tc.claimed {
				require.NoError(t, err)
				return
			}
			require.Error(t, err, "%s produces nothing and may not claim bytes", tc.role)
		})
	}
}

func TestAddFile_UnclaimedBytesAreFine(t *testing.T) {
	inv := NewInventory()
	require.NoError(t, inv.AddFile(&FileEntry{Name: "v1.1-000000-000500-headers.seg"}),
		"a scan reports files it did not produce; nobody is the honest answer")
}
