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
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p-pubsub/partialmessages"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/gossip"
	serviceintf "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

const (
	// groupIDVersion is the first byte of the group IDs of Gloas and later forks.
	groupIDVersion = 0x01
	groupIDLength  = 1 + length.Hash + 8

	// refreshInterval is how often the node checks which peers need a message about the columns of recent blocks.
	refreshInterval = time.Second

	// Limits for received cell messages that are not decoded yet.
	maxQueuedMessages = 1024
	maxQueuedBytes    = 32 << 20
	maxQueuedPerPeer  = 256

	maxQueuedFeedback = 1024
)

var (
	errUnknownGroupVersion = errors.New("unknown group ID version")

	receivedCellsCounter   = metrics.GetOrCreateCounter("caplin_partial_columns_received_cells_total")
	usefulCellsCounter     = metrics.GetOrCreateCounter("caplin_partial_columns_useful_cells_total")
	sentCellsCounter       = metrics.GetOrCreateCounter("caplin_partial_columns_sent_cells_total")
	droppedMessagesCounter = metrics.GetOrCreateCounter("caplin_partial_columns_dropped_messages_total")
)

type peerStates = map[peer.ID]*peerState

// exchangeConfig connects an exchange to the rest of the node. Only currentSlot is called on the pubsub loop.
type exchangeConfig struct {
	beacon            *clparams.BeaconChainConfig
	heartbeatInterval time.Duration // of gossipsub
	currentSlot       func() uint64
	// block returns an imported block, with the columns whose topics use partial messages. It returns errUnknownBlock if
	// the block is not imported, and another error if the block is invalid.
	block func(root common.Hash) (blockInfo, error)
	// topic returns the topic of a column at the slot. It returns false if the topic does not use partial messages.
	topic func(slot, column uint64) (string, bool)
	// cells applies every gossip rule except the KZG verification. It returns the cells left to verify.
	cells func(ctx context.Context, column uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error)
	// complete is described at assembler.
	complete func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error
}

// exchange trades the cells of data columns with peers over the partial messages of gossipsub. It tells each peer which
// cells the node has and requests the others. It sends a peer only cells that the peer requested.
type exchange struct {
	ctx            context.Context
	config         exchangeConfig
	assembler      *assembler
	maxBlobs       uint64
	maxMessageSize int

	publishPartial func(topic string, groupID []byte, actions partialmessages.PublishActionsFn[*peerState]) error
	peerFeedback   func(topic string, from peer.ID, kind pubsub.PeerFeedbackKind) error

	received chan cellMessage
	wake     chan struct{} // there is something in dirty or feedback

	mu             sync.Mutex // not held during calls to pubsub, the assembler or the functions of the config
	blocks         map[common.Hash]*exchangedBlock
	dirty          map[columnRef]struct{} // columns to publish
	feedback       []feedback
	queuedBytes    int // in received
	queuedMessages map[peer.ID]int

	// These fields are only used on the pubsub loop.
	streams map[peer.ID]*outboundStream
	queued  bool // the last partial message is in the outbound queue of its peer
}

type exchangedBlock struct {
	slot     uint64
	version  clparams.StateVersion
	needed   []uint64
	complete map[uint64]struct{}
}

type columnRef struct {
	root   common.Hash
	column uint64
}

// cellMessage is an encoded sidecar with cells of one column.
type cellMessage struct {
	from    peer.ID
	topic   string
	groupID *cltypes.PartialDataColumnGroupID
	column  uint64
	sidecar []byte
}

type feedback struct {
	topic string
	peer  peer.ID
	kind  pubsub.PeerFeedbackKind
}

func newExchange(ctx context.Context, config exchangeConfig) *exchange {
	maxBlobs := config.beacon.MaxBlobsPerBlockUpperBound()
	x := &exchange{
		ctx:            ctx,
		config:         config,
		maxBlobs:       maxBlobs,
		maxMessageSize: maxSidecarSize(int(maxBlobs)),
		received:       make(chan cellMessage, maxQueuedMessages),
		wake:           make(chan struct{}, 1),
		blocks:         make(map[common.Hash]*exchangedBlock),
		dirty:          make(map[columnRef]struct{}),
		queuedMessages: make(map[peer.ID]int),
		streams:        make(map[peer.ID]*outboundStream),
	}
	x.assembler = newAssembler(ctx, config.complete, x.onReject, x.onProgress)
	return x
}

// maxSidecarSize is the size of an encoded sidecar with all cells: three offsets, the bitlist, the cells and the proofs.
func maxSidecarSize(blobs int) int {
	return 3*4 + blobs/8 + 1 + blobs*(cltypes.BytesPerCell+length.Bytes48)
}

// pubsubOptions returns the options that the pubsub given to start must have.
func (x *exchange) pubsubOptions() []pubsub.Option {
	slot := time.Duration(x.config.beacon.SecondsPerSlot) * time.Second
	return []pubsub.Option{
		pubsub.WithRawTracer(sendTracer{x}),
		pubsub.WithPartialMessagesExtension(&partialmessages.PartialMessagesExtension[*peerState]{
			Logger:             slog.New(slog.DiscardHandler),
			OnIncomingRPC:      x.onIncomingRPC,
			OnEmitGossip:       x.onEmitGossip,
			GroupTTLByHeatbeat: int(2 * slot / x.config.heartbeatInterval),
		}),
	}
}

func (x *exchange) start(ps *pubsub.PubSub) {
	x.publishPartial = func(topic string, groupID []byte, actions partialmessages.PublishActionsFn[*peerState]) error {
		return pubsub.PublishPartial(ps, topic, groupID, actions)
	}
	x.peerFeedback = ps.PeerFeedback
	go x.runPublisher()
	go x.runReceiver()
}

// addBlock starts to request the columns of a block from the peers. It returns an error if the block is not imported.
func (x *exchange) addBlock(root common.Hash) error {
	_, err := x.exchangedBlock(root)
	return err
}

// addColumn takes a full column that the node validated and stored in another way, so that peers can request its cells.
// It returns an error if the block is not imported.
func (x *exchange) addColumn(sidecar *cltypes.DataColumnSidecar) error {
	if !x.isRecent(sidecar.Slot) {
		return nil
	}
	if b, err := x.exchangedBlock(sidecar.BeaconBlockRoot); err != nil || b == nil {
		return err
	}
	return x.assembler.addColumn(sidecar.BeaconBlockRoot, sidecar)
}

// exchangedBlock returns the block and starts its assembly if needed. It returns nil for a block that is too old or has
// no columns to exchange.
func (x *exchange) exchangedBlock(root common.Hash) (*exchangedBlock, error) {
	if b := x.knownBlock(root); b != nil {
		return b, nil
	}
	info, err := x.config.block(root)
	if err != nil {
		return nil, err
	}
	if !x.isRecent(info.slot) || !x.assembler.addBlock(info) {
		return nil, nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	b, ok := x.blocks[root]
	if !ok {
		b = &exchangedBlock{slot: info.slot, version: info.version, needed: info.needed, complete: make(map[uint64]struct{})}
		x.blocks[root] = b
	}
	x.markBlock(root, b)
	return b, nil
}

func (x *exchange) knownBlock(root common.Hash) *exchangedBlock {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.blocks[root]
}

func (x *exchange) isRecent(slot uint64) bool { return isRecent(slot, x.config.currentSlot()) }

// isRecent reports whether peers still exchange columns of the slot.
func isRecent(slot, current uint64) bool { return slot+1 >= current && slot <= current+1 }

// onIncomingRPC runs on the pubsub loop.
func (x *exchange) onIncomingRPC(from peer.ID, peers peerStates, rpc *pb.PartialMessagesExtension) error {
	topic := rpc.GetTopicID()
	groupID, err := decodeGroupID(rpc.GroupID)
	if errors.Is(err, errUnknownGroupVersion) {
		return nil
	}
	if err != nil {
		x.addFeedback(topic, from, pubsub.PeerFeedbackInvalidMessage)
		return err
	}
	column, ok := columnOfTopic(topic)
	if !ok || !x.isRecent(groupID.Slot) {
		return nil
	}
	if len(rpc.PartsMetadata) > 0 {
		available, requests, err := decodeMetadata(rpc.PartsMetadata, x.maxBlobs)
		if err != nil {
			x.addFeedback(topic, from, pubsub.PeerFeedbackInvalidMessage)
			return err
		}
		x.peerState(peers, from).update(available, requests, time.Now())
		x.markColumn(columnRef{root: groupID.BeaconBlockRoot, column: column})
	}
	if len(rpc.PartialMessage) > 0 && !x.enqueue(cellMessage{from: from, topic: topic, groupID: groupID, column: column, sidecar: rpc.PartialMessage}) {
		droppedMessagesCounter.Inc()
	}
	return nil
}

// peerState returns the state of the peer. State from an earlier outbound stream does not count: pubsub can keep it if
// the inbound stream closed first. But a peer can send messages before the new outbound stream is open.
func (x *exchange) peerState(peers peerStates, id peer.ID) *peerState {
	p, stream := peers[id], x.streams[id]
	if p == nil || p.stream != nil && p.stream != stream {
		p = &peerState{}
		peers[id] = p
	}
	p.stream = stream
	return p
}

// onEmitGossip runs on the pubsub loop. Like full messages, only complete columns are announced to peers outside the
// mesh. A peer that is not told now can be chosen again at a later heartbeat.
func (x *exchange) onEmitGossip(topic string, id []byte, gossipPeers []peer.ID, peers peerStates) {
	groupID, err := decodeGroupID(id)
	column, ok := columnOfTopic(topic)
	if err == nil && ok && x.isComplete(columnRef{root: groupID.BeaconBlockRoot, column: column}) {
		x.markColumn(columnRef{root: groupID.BeaconBlockRoot, column: column})
		return
	}
	for _, id := range gossipPeers {
		delete(peers, id)
	}
}

func (x *exchange) isComplete(ref columnRef) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	b, ok := x.blocks[ref.root]
	if !ok {
		return false
	}
	_, ok = b.complete[ref.column]
	return ok
}

// enqueue returns false if the message is too large or the queue is full.
func (x *exchange) enqueue(m cellMessage) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(m.sidecar) > x.maxMessageSize || len(x.received) == cap(x.received) ||
		x.queuedBytes+len(m.sidecar) > maxQueuedBytes || x.queuedMessages[m.from] >= maxQueuedPerPeer {
		return false
	}
	x.queuedBytes += len(m.sidecar)
	x.queuedMessages[m.from]++
	x.received <- m // does not block: only enqueue sends, and it holds the lock
	return true
}

func (x *exchange) runReceiver() {
	for {
		select {
		case <-x.ctx.Done():
			return
		case m := <-x.received:
			x.mu.Lock()
			x.queuedBytes -= len(m.sidecar)
			if x.queuedMessages[m.from]--; x.queuedMessages[m.from] == 0 {
				delete(x.queuedMessages, m.from)
			}
			x.mu.Unlock()
			if err := x.receive(m); err != nil && !serviceintf.IsIgnore(err) {
				log.Debug("[partialcolumns] received invalid cells", "peer", m.from, "column", m.column, "err", err)
				x.addFeedback(m.topic, m.from, pubsub.PeerFeedbackInvalidMessage)
			}
		}
	}
}

// receive hands the cells of a message to the assembler. It returns an error if the message is invalid or ignored.
func (x *exchange) receive(m cellMessage) error {
	root := m.groupID.BeaconBlockRoot
	b, err := x.exchangedBlock(root)
	if errors.Is(err, errUnknownBlock) {
		return nil
	}
	if err != nil {
		return err
	}
	if b == nil || !slices.Contains(b.needed, m.column) {
		return nil
	}
	if topic, ok := x.config.topic(b.slot, m.column); !ok || topic != m.topic {
		return nil
	}
	sidecar := cltypes.NewPartialDataColumnSidecar(b.version)
	if err := decodeCanonicalSSZ(sidecar, m.sidecar, b.version); err != nil {
		return err
	}
	cells, err := x.config.cells(x.ctx, m.column, m.groupID, sidecar)
	if err != nil {
		return err
	}
	receivedCellsCounter.AddInt(len(cells))
	// The assembler reports invalid cells to onReject. After any other error, other peers have to send the cells.
	if err := x.assembler.addCells(string(m.from), root, cells); err != nil {
		log.Trace("[partialcolumns] dropped cells", "peer", m.from, "column", m.column, "err", err)
	}
	return nil
}

func (x *exchange) onReject(source string, root common.Hash, column uint64) {
	x.addColumnFeedback(root, column, pubsub.PeerFeedbackInvalidMessage, source)
}

func (x *exchange) onProgress(root common.Hash, column uint64, added int, sources []string) {
	usefulCellsCounter.AddInt(added)
	x.markColumn(columnRef{root: root, column: column})
	x.addColumnFeedback(root, column, pubsub.PeerFeedbackUsefulMessage, sources...)
}

func (x *exchange) addColumnFeedback(root common.Hash, column uint64, kind pubsub.PeerFeedbackKind, sources ...string) {
	b := x.knownBlock(root)
	if b == nil || len(sources) == 0 {
		return
	}
	topic, ok := x.config.topic(b.slot, column)
	if !ok {
		return
	}
	for _, source := range sources {
		x.addFeedback(topic, peer.ID(source), kind)
	}
}

func (x *exchange) addFeedback(topic string, from peer.ID, kind pubsub.PeerFeedbackKind) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.feedback) < maxQueuedFeedback {
		x.feedback = append(x.feedback, feedback{topic: topic, peer: from, kind: kind})
		x.wakePublisher()
	}
}

// markColumn publishes the column again, if its block is under assembly.
func (x *exchange) markColumn(ref columnRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if b, ok := x.blocks[ref.root]; ok && slices.Contains(b.needed, ref.column) {
		x.dirty[ref] = struct{}{}
		x.wakePublisher()
	}
}

// markBlock publishes all columns of the block again. The caller holds the lock.
func (x *exchange) markBlock(root common.Hash, b *exchangedBlock) {
	for _, column := range b.needed {
		x.dirty[columnRef{root: root, column: column}] = struct{}{}
	}
	x.wakePublisher()
}

func (x *exchange) wakePublisher() {
	select {
	case x.wake <- struct{}{}:
	default:
	}
}

func (x *exchange) runPublisher() {
	ticker := time.NewTicker(refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-x.ctx.Done():
			return
		case <-ticker.C:
			x.refresh()
		case <-x.wake:
		}
		// The set is emptied before the columns are read, so a change during the loop is published next time.
		dirty, feedback := x.takeWork()
		for ref := range dirty {
			if err := x.publish(ref); err != nil {
				log.Debug("[partialcolumns] failed to publish a column", "blockRoot", ref.root, "column", ref.column, "err", err)
			}
		}
		for _, f := range feedback {
			if err := x.peerFeedback(f.topic, f.peer, f.kind); err != nil {
				log.Debug("[partialcolumns] failed to report a peer", "peer", f.peer, "err", err)
			}
		}
	}
}

func (x *exchange) takeWork() (map[columnRef]struct{}, []feedback) {
	x.mu.Lock()
	defer x.mu.Unlock()
	dirty, feedback := x.dirty, x.feedback
	x.dirty, x.feedback = make(map[columnRef]struct{}), nil
	return dirty, feedback
}

// refresh forgets old blocks and publishes the columns of the others again, for new mesh peers and repeated requests.
func (x *exchange) refresh() {
	current := x.config.currentSlot()
	x.mu.Lock()
	defer x.mu.Unlock()
	for root, b := range x.blocks {
		if !isRecent(b.slot, current) {
			delete(x.blocks, root)
			continue
		}
		x.markBlock(root, b)
	}
}

// publish sends each peer what it needs to know or requested about the column.
func (x *exchange) publish(ref columnRef) error {
	column, ok := x.assembler.snapshot(ref.root, ref.column)
	if !ok {
		x.forget(ref.root)
		return nil
	}
	topic, ok := x.config.topic(column.slot, column.index)
	if !ok {
		return nil
	}
	if column.missing == 0 {
		x.setComplete(ref)
	}
	have := column.have()
	metadata, err := encodeMetadata(column.version, have)
	if err != nil {
		return err
	}
	return x.publishPartial(topic, encodeGroupID(column.root, column.slot), func(peers peerStates, requestsPartial func(peer.ID) bool) iter.Seq2[peer.ID, partialmessages.PublishAction] {
		return func(yield func(peer.ID, partialmessages.PublishAction) bool) {
			now := time.Now()
			encoded := make(map[string][]byte)
			for id := range peers {
				p := x.peerState(peers, id)
				if p.stream == nil {
					continue
				}
				action := partialmessages.PublishAction{EncodedPartsMetadata: metadata}
				var cells bitfield.Bitlist
				if requestsPartial(id) {
					cells = p.wantedCells(column)
				}
				switch {
				case cells.Count() > 0:
					// Always with the metadata: Lighthouse can drop cells of a peer whose metadata it does not know.
					message, ok := encoded[string(cells)]
					if !ok {
						message, action.Err = column.encodeCells(cells)
						encoded[string(cells)] = message
					}
					action.EncodedPartialMessage = message
				case !p.needsMetadata(column, have, now):
					continue
				}
				x.queued = false
				if !yield(id, action) {
					return
				}
				if x.queued { // otherwise the outbound queue was full, and the next refresh tries again
					p.delivered(have, cells, now)
					sentCellsCounter.AddInt(int(cells.Count()))
				}
			}
		}
	})
}

func (x *exchange) forget(root common.Hash) {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.blocks, root)
}

func (x *exchange) setComplete(ref columnRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if b, ok := x.blocks[ref.root]; ok {
		b.complete[ref.column] = struct{}{}
	}
}

func encodeGroupID(root common.Hash, slot uint64) []byte {
	id := make([]byte, 0, groupIDLength)
	id = append(id, groupIDVersion)
	id = append(id, root[:]...)
	return binary.LittleEndian.AppendUint64(id, slot)
}

func decodeGroupID(id []byte) (*cltypes.PartialDataColumnGroupID, error) {
	if len(id) > 0 && id[0] != groupIDVersion {
		return nil, errUnknownGroupVersion
	}
	if len(id) != groupIDLength {
		return nil, fmt.Errorf("group ID has %d bytes, want %d", len(id), groupIDLength)
	}
	groupID := &cltypes.PartialDataColumnGroupID{}
	if err := groupID.DecodeSSZ(id[1:], int(clparams.GloasVersion)); err != nil {
		return nil, err
	}
	return groupID, nil
}

// columnOfTopic returns the column of a data column topic. Each subnet has one column.
func columnOfTopic(topic string) (uint64, bool) {
	name := gossip.ExtractTopicName(topic)
	if !gossip.IsTopicDataColumnSidecar(name) {
		return 0, false
	}
	column, err := strconv.ParseUint(name[strings.LastIndexByte(name, '_')+1:], 10, 64)
	return column, err == nil
}

// sendTracer tells the exchange which partial messages reach the outbound queues, and when a stream to a peer opens or
// closes.
type sendTracer struct{ *exchange }

// SendRPC runs on the pubsub loop for partial messages, before the loop of publish continues.
func (t sendTracer) SendRPC(rpc *pubsub.RPC, _ peer.ID) {
	if rpc.Partial != nil {
		t.queued = true
	}
}

func (t sendTracer) OnNewOutboundStream(p peer.ID, _ protocol.ID) { t.streams[p] = &outboundStream{} }
func (t sendTracer) OnClosedOutboundStream(p peer.ID)             { delete(t.streams, p) }

func (sendTracer) Join(string)                                          {}
func (sendTracer) Leave(string)                                         {}
func (sendTracer) Graft(peer.ID, string)                                {}
func (sendTracer) Prune(peer.ID, string)                                {}
func (sendTracer) ValidateMessage(*pubsub.Message)                      {}
func (sendTracer) DeliverMessage(*pubsub.Message)                       {}
func (sendTracer) RejectMessage(*pubsub.Message, string)                {}
func (sendTracer) DuplicateMessage(*pubsub.Message)                     {}
func (sendTracer) ThrottlePeer(peer.ID)                                 {}
func (sendTracer) RecvRPC(*pubsub.RPC)                                  {}
func (sendTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}
func (sendTracer) DropRPC(*pubsub.RPC, peer.ID)                         {}
func (sendTracer) UndeliverableMessage(*pubsub.Message)                 {}
