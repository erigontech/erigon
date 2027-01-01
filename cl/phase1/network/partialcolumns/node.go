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
	"context"
	"fmt"
	"slices"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
)

// Node connects the exchange of cells to the rest of Caplin.
type Node struct {
	exchange *exchange
	deps     Deps // set by Start
}

type Deps struct {
	Custody    peerdasstate.PeerDasStateReader
	ForkChoice forkchoice.ForkChoiceStorageReader
	Blocks     services.BlockService
	Columns    services.DataColumnSidecarService
	Topics     interface {
		// PartialColumnTopic returns the topic of a column at the slot. It returns false if the topic does not use partial
		// messages.
		PartialColumnTopic(slot, column uint64) (string, bool)
	}
	Syncing    func() bool
	PeerUseful func(peer.ID)
}

func NewNode(ctx context.Context, beacon *clparams.BeaconChainConfig, currentSlot func() uint64) *Node {
	return &Node{exchange: newExchange(ctx, beacon, currentSlot)}
}

// PubsubOptions returns the options that the pubsub given to Start must have.
func (n *Node) PubsubOptions() []pubsub.Option { return n.exchange.pubsubOptions() }

// Start must be called before the gossip services are registered. The methods below can only be called after it.
func (n *Node) Start(ps *pubsub.PubSub, events *beaconevents.EventEmitter, deps Deps) {
	n.deps = deps
	n.exchange.start(ps, nodeFuncs{
		block:    n.block,
		topic:    deps.Topics.PartialColumnTopic,
		cells:    deps.Columns.PreparePartial,
		complete: deps.Columns.ImportColumns,
		useful:   deps.PeerUseful,
	})
	stream := make(chan *beaconevents.EventStream, 16)
	go n.watchImports(stream, events.State().Subscribe(stream))
}

func (n *Node) NeedsColumn(column uint64) bool {
	columns, err := n.deps.Custody.GetMyCustodyColumns()
	return err == nil && columns[column]
}

func (n *Node) OfferColumn(encoded []byte, version clparams.StateVersion) error {
	sidecar := &cltypes.DataColumnSidecar{}
	if err := sidecar.DecodeSSZ(encoded, int(version)); err != nil {
		return err
	}
	n.exchange.offerColumn(sidecar)
	return nil
}

// RequestColumns is called when the execution client has no more columns of the block for the node.
func (n *Node) RequestColumns(root common.Hash, slot uint64) { n.exchange.requestColumns(root, slot) }

func (n *Node) watchImports(stream <-chan *beaconevents.EventStream, subscription event.Subscription) {
	defer subscription.Unsubscribe()
	for {
		select {
		case <-n.exchange.ctx.Done():
			return
		case e := <-stream:
			if block, ok := e.Data.(*beaconevents.BlockData); ok {
				n.exchange.addBlock(block.Block, block.Slot)
			}
		}
	}
}

// block is described at nodeFuncs.
func (n *Node) block(root common.Hash) (info blockInfo, imported bool, err error) {
	if n.deps.Syncing() {
		return blockInfo{}, false, errUnknownBlock
	}
	block, imported := n.importedBlock(root)
	if !imported {
		if n.deps.ForkChoice.FailedStateTransition(root) {
			return blockInfo{}, false, fmt.Errorf("block %s is invalid", root)
		}
		var ok bool
		if block, ok = n.deps.Blocks.PublishedBlock(root); !ok {
			return blockInfo{}, false, errUnknownBlock
		}
	}
	custody, err := n.deps.Custody.GetMyCustodyColumns()
	if err != nil {
		return blockInfo{}, false, err
	}
	info = blockInfo{root: root, slot: block.Block.Slot, version: block.Version(), commitments: block.GetBlobKzgCommitments()}
	for column := range custody {
		if _, partial := n.deps.Topics.PartialColumnTopic(info.slot, column); partial {
			info.needed = append(info.needed, column)
		}
	}
	slices.Sort(info.needed)
	return info, imported, nil
}

// importedBlock needs the header, because fork choice stores a block before its state transition.
func (n *Node) importedBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if _, ok := n.deps.ForkChoice.GetHeader(root); !ok {
		return nil, false
	}
	return n.deps.ForkChoice.GetBlock(root)
}
