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

package partialcolumns

import (
	"errors"
	"maps"
	"time"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

const (
	// requestDelay is how long a new block waits for its columns from the execution client before the node requests them
	// from the peers. If the wait is too short, peers send columns that the node builds itself.
	requestDelay = 500 * time.Millisecond

	maxPendingBlocks = 8
)

// pendingBlock is news about a block that runPending did not handle yet.
type pendingBlock struct {
	slot      uint64
	imported  bool
	requested bool
	columns   map[uint64]*cltypes.DataColumnSidecar // full columns by index
}

// addBlock takes a block that was imported. The columns that the node needs for the block must not change afterwards.
func (x *exchange) addBlock(root common.Hash, slot uint64) {
	x.updatePending(root, &pendingBlock{slot: slot, imported: true})
}

// requestColumns ends the wait for columns from the execution client. The node then requests the missing ones from the
// peers, but not before the import of the block.
func (x *exchange) requestColumns(root common.Hash, slot uint64) {
	x.updatePending(root, &pendingBlock{slot: slot, requested: true})
}

// offerColumn takes a full column that the node needs and that it validated or built, so that peers can request its cells.
// The sidecar must not change afterwards.
func (x *exchange) offerColumn(sidecar *cltypes.DataColumnSidecar) {
	x.updatePending(sidecar.BeaconBlockRoot, &pendingBlock{
		slot:    sidecar.Slot,
		columns: map[uint64]*cltypes.DataColumnSidecar{sidecar.Index: sidecar},
	})
}

func (x *exchange) updatePending(root common.Hash, news *pendingBlock) {
	if !x.isRecent(news.slot) {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.mergePending(root, news)
	wake(x.wakePending)
}

// mergePending is called with the lock. If there are too many blocks, it drops the oldest one.
func (x *exchange) mergePending(root common.Hash, news *pendingBlock) {
	p := x.pending[root]
	if p == nil {
		x.pending[root] = news
		if len(x.pending) > maxPendingBlocks {
			oldest := root
			for other, p := range x.pending {
				if p.slot < x.pending[oldest].slot {
					oldest = other
				}
			}
			delete(x.pending, oldest)
		}
		return
	}
	p.imported = p.imported || news.imported
	p.requested = p.requested || news.requested
	if p.columns == nil {
		p.columns = news.columns
		return
	}
	maps.Copy(p.columns, news.columns)
}

func (x *exchange) runPending() {
	for {
		select {
		case <-x.ctx.Done():
			return
		case <-x.wakePending:
		}
		for root, p := range x.takePending() {
			if x.isRecent(p.slot) && !x.handlePending(root, p) {
				x.mu.Lock()
				x.mergePending(root, p)
				x.mu.Unlock()
			}
		}
	}
}

func (x *exchange) takePending() map[common.Hash]*pendingBlock {
	x.mu.Lock()
	defer x.mu.Unlock()
	pending := x.pending
	x.pending = make(map[common.Hash]*pendingBlock)
	return pending
}

// handlePending returns false if it has to be called again later.
func (x *exchange) handlePending(root common.Hash, p *pendingBlock) bool {
	if b := x.knownBlock(root); b == nil || !b.imported {
		info, imported, err := x.node.block(root)
		if errors.Is(err, errUnknownBlock) || err == nil && imported && !p.imported {
			return false // the import can still change which columns the node needs
		}
		if err != nil {
			log.Debug("[partialcolumns] dropped the columns of a block", "blockRoot", root, "err", err)
			return true
		}
		if !x.startAssembly(info) {
			return true
		}
	}
	for _, column := range p.columns {
		_ = x.assembler.addColumn(root, column) // fails only if newer blocks took the place of this one
	}
	x.updateBlock(root, p.imported, p.requested)
	return true
}

// startAssembly also adds new columns to a block under assembly. It returns false if the block is too old or has no columns
// to exchange.
func (x *exchange) startAssembly(info blockInfo) bool {
	if !x.isRecent(info.slot) {
		return false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	dropped, ok := x.assembler.addBlock(info)
	if !ok {
		return false
	}
	delete(x.blocks, dropped)
	old := x.blocks[info.root]
	x.blocks[info.root] = &exchangedBlock{slot: info.slot, version: info.version, needed: info.needed, requested: old != nil && old.requested}
	return true
}

// updateBlock publishes the columns of the block when the node starts to request them.
func (x *exchange) updateBlock(root common.Hash, imported, requested bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	b := x.blocks[root]
	if b == nil || b.imported && b.requested {
		return
	}
	if imported && !b.imported {
		b.imported = true
		time.AfterFunc(requestDelay, func() { x.updateBlock(root, false, true) })
	}
	b.requested = b.requested || requested
	if b.imported && b.requested {
		x.markBlock(root, b)
	}
}

// requests reports whether the node requests the missing cells of the block.
func (x *exchange) requests(root common.Hash) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	b := x.blocks[root]
	return b != nil && b.imported && b.requested
}
