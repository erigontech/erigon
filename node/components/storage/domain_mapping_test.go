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

// regenerateBoundaryStepFiles aborts the unwind on a domain it cannot map,
// so a domain the layout names and this mapping does not is a refusal the
// node cannot clear.
func TestEveryNamedDomainMapsToAKVDomain(t *testing.T) {
	for _, d := range snapshot.AllDomains {
		_, ok := snapshotDomainToKVDomain(d)
		require.True(t, ok, "snapshot.Domain %q has no kv.Domain", d)
	}
}
