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

	"github.com/erigontech/erigon/db/state/statecfg"

	"github.com/stretchr/testify/require"
)

func TestPrimaryOfAgreesWithMembership(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, primary := range []string{
		"domain/v2.0-accounts.392-394.kv",
		"domain/v2.2-commitment.392-394.kv",
		"history/v2.1-accounts.392-394.v",
		"idx/v3.1-accounts.392-394.ef",
		"v1.1-000000-000500-headers.seg",
		"v1.1-000008-000016-transactions-ep.seg",
	} {
		members, ok := Members(primary)
		require.True(t, ok, primary)

		var declared string
		for _, m := range members {
			if m.Role == RolePrimary {
				declared = m.Name
			}
		}
		require.NotEmpty(t, declared, primary)

		for _, m := range members {
			got, ok := PrimaryOf(m.Name)
			require.True(t, ok, m.Name)
			require.Equal(t, declared, got, "member %s", m.Name)
		}
	}
}
