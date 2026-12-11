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

package txpool

import (
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// Tests that announce state instead of committing it need every announced account
// to stay visible until an incomplete batch, the way committed state would.
type announcedStateCache struct {
	*kvcache.LatestBatchCache
	mu        sync.Mutex
	announced []*remoteproto.StateChange
}

func newAnnouncedStateCache() *announcedStateCache {
	return &announcedStateCache{LatestBatchCache: kvcache.NewLatestBatchCache()}
}

func (c *announcedStateCache) OnNewBlock(sc *remoteproto.StateChangeBatch) {
	if sc == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if sc.StateChangesIncomplete {
		c.announced = nil
	}
	for _, change := range sc.ChangeBatch {
		c.announced = append(c.announced, proto.Clone(change).(*remoteproto.StateChange)) // callers reuse their batches
	}
	c.LatestBatchCache.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId:         sc.StateVersionId,
		StateChangesIncomplete: sc.StateChangesIncomplete,
		ChangeBatch:            c.announced,
	})
}
