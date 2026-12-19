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

package flow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
)

// spec:Ownership.owner
// spec:Ownership.published_is_the_downloaders
//
// Publication, not a live offer, settles who owns a name. No peer has to be
// serving it right now for its bytes to be agreed, and whether one is changes
// as peers come and go.
func TestIsPublished_TheLedgerNamesItWithNoPeerServingIt(t *testing.T) {
	o, _ := canonicalTestOrch(t, 20*time.Millisecond)

	require.False(t, o.IsPublished("v3.0-commitment.407-408.kv"),
		"nothing names it, so a producer may establish it")

	o.SetCatalogue(func() snapcfg.PreverifiedItems {
		return snapcfg.PreverifiedItems{
			catalogueItem("v3.0-commitment.407-408.kv", 0xab),
		}
	})

	require.True(t, o.IsPublished("v3.0-commitment.407-408.kv"),
		"the ledger names it, so its bytes are agreed")
	require.False(t, o.IsPublished("v3.0-commitment.408-409.kv"),
		"a neighbouring coordinate the ledger does not name is still the producer's")
}
