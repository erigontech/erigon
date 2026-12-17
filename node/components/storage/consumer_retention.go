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
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// consumerRetention narrows what the orchestrator fetches to what this node's
// retention policy lets it read. A supplier naming a deeper range is the
// archive working, not a reason to pay disk and bandwidth for a range no read
// can reach. Nil for a policy that keeps everything, which the orchestrator
// reads as no narrowing at all.
func consumerRetention(pruneMode prune.Mode, cc *chain.Config) flow.Wanted {
	if !pruneMode.Initialised || (!pruneMode.History.Enabled() && !pruneMode.Blocks.Enabled()) {
		return nil
	}
	return func(e *snapshot.FileEntry, offer flow.Offer) bool {
		return snapshotsync.NewPruneKeeper(pruneMode, cc, offer.BlockTip, offer.FrontierStep).Keeps(e.Name)
	}
}
