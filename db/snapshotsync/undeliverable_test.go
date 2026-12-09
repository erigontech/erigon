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

package snapshotsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
)

// A node must not offer a canonical name whose bytes it cannot deliver. An
// unwind cuts a canonical range and the merge ladder later rebuilds that name
// from different pieces, so the local copy is a different artefact under an
// agreed name - offering it promises bytes no peer will accept.
func TestUndeliverableEntries(t *testing.T) {
	t.Parallel()

	canonical := []snapcfg.PreverifiedItems{{
		preverified.Item{Name: "domain/v2.0-accounts.256-384.kv", Hash: "aaa"},
		preverified.Item{Name: "v1.1-004110-004120-transactions.seg", Hash: "bbb"},
	}}

	adv := snapcfg.PreverifiedItems{
		// canonical name, our bytes differ — cannot deliver
		preverified.Item{Name: "domain/v2.0-accounts.256-384.kv", Hash: "zzz"},
		// canonical name, same bytes — fine
		preverified.Item{Name: "v1.1-004110-004120-transactions.seg", Hash: "bbb"},
		// not canonical at all — ours to offer
		preverified.Item{Name: "domain/v2.0-accounts.256-380.kv", Hash: "ccc"},
	}

	got := UndeliverableEntries(adv, canonical)
	require.Len(t, got, 1)
	require.Equal(t, "domain/v2.0-accounts.256-384.kv", got[0].Name)
	require.Equal(t, "zzz", got[0].OwnHash)
	require.Equal(t, "aaa", got[0].CanonicalHash)

	t.Run("a name canonical holds under several hashes matches any of them", func(t *testing.T) {
		multi := []snapcfg.PreverifiedItems{
			{preverified.Item{Name: "x.kv", Hash: "h1"}},
			{preverified.Item{Name: "x.kv", Hash: "h2"}},
		}
		require.Empty(t, UndeliverableEntries(snapcfg.PreverifiedItems{
			preverified.Item{Name: "x.kv", Hash: "h2"},
		}, multi))
	})

	t.Run("no canonical set means nothing is undeliverable", func(t *testing.T) {
		require.Empty(t, UndeliverableEntries(adv, nil))
	})
}
