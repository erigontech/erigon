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
	"path"
	"testing"

	"github.com/stretchr/testify/require"
)

// Producers disagree on how a member is spelled: the lifecycle scan registers
// layout paths, Provider normalises to the bare basename. A set that only
// recognises one of them never completes, and the other spelling reads as a
// file that belongs to no set.
func TestSetMembershipIgnoresSpelling(t *testing.T) {
	const primary = "domain/v2.0-accounts.392-394.kv"

	for _, tc := range []struct {
		name  string
		spell func(string) string
	}{
		{"basename", path.Base},
		{"layout", func(s string) string { return s }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := NewInventory()
			key, err := inv.Establish(actor(inv, Builder), primary)
			require.NoError(t, err)

			members, ok := Members(primary)
			require.True(t, ok)
			for _, m := range members {
				require.NoError(t, inv.AddMember(actor(inv, Builder), tc.spell(m.Name)), m.Name)
			}

			require.NoError(t, inv.PublishSet(actor(inv, Builder), key))
			require.Equal(t, SetComplete, inv.StateOf(key))
		})
	}
}
