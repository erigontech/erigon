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

	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/node/components/storage/flow"
)

// A block-distance policy keeps the window below the tip, and a beacon-block
// name measures slots that run far past it. Counting one as a block file puts
// the whole window below the horizon, so a node fetches headers and no bodies
// and cannot execute a block.
func TestMinimalRetentionKeepsTheBlockWindowBesideABeaconBlockOffer(t *testing.T) {
	t.Parallel()

	const sampleHash = "0123456789abcdef0123456789abcdef01234567"
	names := []string{
		"v1.1-004220-004221-headers.seg",
		"v1.0-004220-004221-bodies.seg",
		"v1.0-004220-004221-transactions.seg",
		"v1.1-004570-004580-beaconblocks.idx",
		"domain/v2.0-commitment.406-407.kv",
	}
	items := make(snapcfg.PreverifiedItems, 0, len(names))
	for _, name := range names {
		items = append(items, preverified.Item{Name: name, Hash: sampleHash})
	}

	kept := make(map[string]struct{})
	for _, e := range flow.Narrow(buildBootstrapManifest(items, nil),
		consumerRetention(prune.MinimalMode, nil)).Blocks {
		kept[e.Name] = struct{}{}
	}

	require.Contains(t, kept, "v1.0-004220-004221-bodies.seg")
	require.Contains(t, kept, "v1.0-004220-004221-transactions.seg")
	require.Contains(t, kept, "v1.1-004220-004221-headers.seg")
}
