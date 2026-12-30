// Copyright 2024 The Erigon Authors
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

package p2p

import (
	"context"
	"sync"

	"github.com/hashicorp/golang-lru/v2/simplelru"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

func NewPeerTracker(logger log.Logger, peerEventRegistrar peerEventRegistrar, opts ...PeerTrackerOption) *PeerTracker {
	previous, err := simplelru.NewLRU[PeerId, *peerSyncProgress](1024, nil)
	if err != nil {
		panic(err)
	}
	// Retain IDs separately so late first reports survive a replay without
	// allowing idle peers to evict known missing ranges.
	idle, err := simplelru.NewLRU[PeerId, struct{}](1024, nil)
	if err != nil {
		panic(err)
	}
	pt := &PeerTracker{
		withdrawnIdle:           idle,
		previousProgress:        previous,
		logger:                  logger,
		peerEventRegistrar:      peerEventRegistrar,
		peerSyncProgresses:      map[PeerId]*peerSyncProgress{},
		peerKnownBlockAnnounces: map[PeerId]simplelru.LRUCache[common.Hash, struct{}]{},
		peerShuffle:             RandPeerShuffle,
	}

	for _, opt := range opts {
		opt(pt)
	}

	return pt
}

type PeerTracker struct {
	logger                  log.Logger
	peerEventRegistrar      peerEventRegistrar
	mu                      sync.Mutex
	peerSyncProgresses      map[PeerId]*peerSyncProgress
	withdrawnIdle           *simplelru.LRU[PeerId, struct{}]
	previousProgress        *simplelru.LRU[PeerId, *peerSyncProgress]
	peerKnownBlockAnnounces map[PeerId]simplelru.LRUCache[common.Hash, struct{}]
	peerShuffle             PeerShuffle
}

func (pt *PeerTracker) Run(ctx context.Context) error {
	pt.logger.Info(peerTrackerLogPrefix("running peer tracker component"))

	peerEventUnreg := pt.peerEventRegistrar.RegisterPeerEventObserver(
		newPeerEventObserver(pt), func(opts *registerOptions) {
			opts.replayConnectedCtx = ctx
			opts.tracker = pt
		},
	)
	defer peerEventUnreg()

	hashAnnouncesUnreg := pt.peerEventRegistrar.RegisterNewBlockHashesObserver(newBlockHashAnnouncesObserver(pt))
	defer hashAnnouncesUnreg()

	blockAnnouncesUnreg := pt.peerEventRegistrar.RegisterNewBlockObserver(newBlockAnnouncesObserver(pt))
	defer blockAnnouncesUnreg()

	<-ctx.Done()
	return ctx.Err()
}

func (pt *PeerTracker) ListPeers() []*PeerId {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	peerIds := make([]*PeerId, 0, len(pt.peerSyncProgresses))
	for _, peerSyncProgress := range pt.peerSyncProgresses {
		peerIds = append(peerIds, peerSyncProgress.peerId)
	}
	pt.peerShuffle(peerIds)
	return peerIds
}

func (pt *PeerTracker) ListPeersMayHaveBlockNum(blockNum uint64) []*PeerId {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	var peerIds []*PeerId
	for _, peerSyncProgress := range pt.peerSyncProgresses {
		if peerSyncProgress.peerMayHaveBlockNum(blockNum) {
			peerIds = append(peerIds, peerSyncProgress.peerId)
		}
	}

	pt.peerShuffle(peerIds)

	return peerIds
}

func (pt *PeerTracker) BlockNumPresent(peerId *PeerId, blockNum uint64) {
	pt.updatePeerSyncProgress(peerId, func(psp *peerSyncProgress) {
		psp.blockNumPresent(blockNum)
	})
}

func (pt *PeerTracker) BlockNumMissing(peerId *PeerId, blockNum uint64) {
	pt.updatePeerSyncProgress(peerId, func(psp *peerSyncProgress) {
		psp.blockNumMissing(blockNum)
	})
}

func (pt *PeerTracker) BALNumMissing(peerId *PeerId, blockNum uint64) {
	pt.updatePeerSyncProgress(peerId, func(psp *peerSyncProgress) {
		psp.balNumMissing(blockNum)
	})
}

func (pt *PeerTracker) PeerMayHaveBALNum(peerId *PeerId, blockNum uint64) bool {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	progress := pt.progress(*peerId)
	return progress == nil || progress.peerMayHaveBALNum(blockNum)
}

func (pt *PeerTracker) ListPeersMayMissBlockHash(blockHash common.Hash) []*PeerId {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	var peerIds []*PeerId
	for peerId, knownBlockAnnounces := range pt.peerKnownBlockAnnounces {
		if !knownBlockAnnounces.Contains(blockHash) {
			peerId := peerId
			peerIds = append(peerIds, &peerId)
		}
	}

	pt.peerShuffle(peerIds)
	return peerIds
}

func (pt *PeerTracker) BlockHashPresent(peerId *PeerId, blockHash common.Hash) {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	announcesLru, ok := pt.peerKnownBlockAnnounces[*peerId]
	if !ok || announcesLru.Contains(blockHash) {
		return
	}

	announcesLru.Add(blockHash, struct{}{})
}

// With pt.mu held, withdraw peers absent from every other sentry. Late responses can
// update their saved ranges without making them eligible for new requests.
func (pt *PeerTracker) resetPeers(remaining map[PeerId]int) {
	for id, progress := range pt.peerSyncProgresses {
		if remaining[id] == 0 {
			pt.saveWithdrawn(id, progress)
			delete(pt.peerSyncProgresses, id)
			delete(pt.peerKnownBlockAnnounces, id)
		}
	}
}

func (pt *PeerTracker) saveWithdrawn(id PeerId, p *peerSyncProgress) {
	if !p.minMissingBlockNumTsExpired() || !p.maxMissingBALNumTsExpired() {
		pt.withdrawnIdle.Remove(id)
		pt.previousProgress.Add(id, p)
	} else {
		pt.previousProgress.Remove(id)
		pt.withdrawnIdle.Add(id, struct{}{})
	}
}

func (pt *PeerTracker) progress(id PeerId) *peerSyncProgress {
	if p := pt.peerSyncProgresses[id]; p != nil {
		return p
	}
	p, _ := pt.previousProgress.Get(id)
	return p
}

func (pt *PeerTracker) PeerDisconnected(peerId *PeerId) {
	pt.logger.Trace(peerTrackerLogPrefix("peer disconnected"), "peerId", peerId.String())

	pt.mu.Lock()
	defer pt.mu.Unlock()

	pt.peerDisconnected(peerId)
}

func (pt *PeerTracker) peerDisconnected(peerId *PeerId) {
	delete(pt.peerSyncProgresses, *peerId)
	delete(pt.peerKnownBlockAnnounces, *peerId)
}

func (pt *PeerTracker) PeerConnected(peerId *PeerId) {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	pt.peerConnected(peerId)
}

func (pt *PeerTracker) peerConnected(peerId *PeerId) {
	pt.logger.Trace(peerTrackerLogPrefix("peer connected"), "peerId", peerId.String())

	peerIdVal := *peerId
	if _, ok := pt.peerSyncProgresses[peerIdVal]; !ok {
		progress, _ := pt.previousProgress.Peek(peerIdVal)
		pt.previousProgress.Remove(peerIdVal)
		pt.withdrawnIdle.Remove(peerIdVal)
		if progress == nil {
			progress = &peerSyncProgress{peerId: peerId}
		}
		pt.peerSyncProgresses[peerIdVal] = progress
	}

	if _, ok := pt.peerKnownBlockAnnounces[peerIdVal]; !ok {
		announcesLru, err := simplelru.NewLRU[common.Hash, struct{}](1024, nil)
		if err != nil {
			panic(err)
		}

		pt.peerKnownBlockAnnounces[peerIdVal] = announcesLru
	}
}

func (pt *PeerTracker) updatePeerSyncProgress(peerId *PeerId, update func(psp *peerSyncProgress)) {
	pt.mu.Lock()
	defer pt.mu.Unlock()

	if p := pt.peerSyncProgresses[*peerId]; p != nil {
		update(p)
		return
	}
	p, ok := pt.previousProgress.Peek(*peerId)
	if !ok {
		if !pt.withdrawnIdle.Contains(*peerId) {
			return
		}
		p = &peerSyncProgress{peerId: peerId}
	}
	update(p)
	pt.saveWithdrawn(*peerId, p)
}

func newPeerEventObserver(pt *PeerTracker) event.Observer[*sentryproto.PeerEvent] {
	return func(message *sentryproto.PeerEvent) {
		peerId := PeerIdFromH512(message.PeerId)
		switch message.EventId {
		case sentryproto.PeerEvent_Connect:
			pt.PeerConnected(peerId)
		case sentryproto.PeerEvent_Disconnect:
			pt.PeerDisconnected(peerId)
		}
	}
}

func newBlockHashAnnouncesObserver(pt *PeerTracker) event.Observer[*DecodedInboundMessage[*eth.NewBlockHashesPacket]] {
	return func(message *DecodedInboundMessage[*eth.NewBlockHashesPacket]) {
		for _, hashOrNum := range *message.Decoded {
			pt.BlockHashPresent(message.PeerId, hashOrNum.Hash)
		}
	}
}

func newBlockAnnouncesObserver(pt *PeerTracker) event.Observer[*DecodedInboundMessage[*eth.NewBlockPacket]] {
	return func(message *DecodedInboundMessage[*eth.NewBlockPacket]) {
		pt.BlockHashPresent(message.PeerId, message.Decoded.Block.Hash())
	}
}

func peerTrackerLogPrefix(message string) string {
	return "[p2p.peerTracker] " + message
}
