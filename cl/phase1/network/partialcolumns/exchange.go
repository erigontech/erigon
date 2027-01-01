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
	"github.com/erigontech/erigon/cl/p2p"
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
	maxQueuedMessages = 1024     // all 128 columns from 8 mesh peers
	maxQueuedBytes    = 32 << 20 // about 760 full columns of 21 blobs
	// One peer cannot take the space of the others.
	maxQueuedMessagesPerPeer = maxQueuedMessages / 4
	maxQueuedBytesPerPeer    = maxQueuedBytes / 4

	maxQueuedFeedback        = maxQueuedMessages // room for one result for each queued message
	maxQueuedFeedbackPerPeer = maxQueuedMessagesPerPeer
)

var (
	errUnknownGroupVersion = errors.New("unknown group ID version")
	errNoBlobs             = errors.New("block has no blobs")

	receivedCellsCounter   = metrics.GetOrCreateCounter("caplin_partial_columns_received_cells_total")
	usefulCellsCounter     = metrics.GetOrCreateCounter("caplin_partial_columns_useful_cells_total")
	sentCellsCounter       = metrics.GetOrCreateCounter("caplin_partial_columns_sent_cells_total")
	droppedMessagesCounter = metrics.GetOrCreateCounter("caplin_partial_columns_dropped_messages_total")
	droppedFeedbackCounter = metrics.GetOrCreateCounter("caplin_partial_columns_dropped_feedback_total")
)

type peerStates = map[peer.ID]*peerState

// nodeFuncs connects an exchange to the rest of the node. None of them is called on the pubsub loop.
type nodeFuncs struct {
	// block returns a block that is imported, or that this node published and has not imported yet. Its needed columns are
	// those whose topics use partial messages. It returns errUnknownBlock if there is no such block or the node is syncing,
	// and another error if the block is invalid.
	block func(root common.Hash) (info blockInfo, imported bool, err error)
	// topic returns the topic of a column at the slot. It returns false if the topic does not use partial messages.
	topic func(slot, column uint64) (string, bool)
	// cells applies every gossip rule except the KZG verification. It returns the cells left to verify.
	cells func(ctx context.Context, column uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error)
	// complete is described at assembler.
	complete func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error
	// useful takes a peer that sent valid cells that the node missed.
	useful func(peer.ID)
}

// exchange exchanges the cells of data columns with peers over the partial messages of gossipsub. It tells each peer which
// cells the node has and requests the others. It sends a peer only cells that the peer requested.
type exchange struct {
	ctx            context.Context
	beacon         *clparams.BeaconChainConfig
	currentSlot    func() uint64 // also called on the pubsub loop
	maxBlobs       uint64
	maxMessageSize int
	outbound       *outbound

	// These fields are set by start.
	node           nodeFuncs
	assembler      *assembler
	publishPartial func(topic string, groupID []byte, actions partialmessages.PublishActionsFn[*peerState]) error
	peerFeedback   func(topic string, from peer.ID, kind pubsub.PeerFeedbackKind) error
	peers          func() []peer.ID // all peers of pubsub

	received      chan cellMessage
	wakePublisher chan struct{} // there is something in dirty or feedback
	wakePending   chan struct{} // there is something new in pending

	// mu is not held during calls to pubsub or nodeFuncs. Of the assembler, only addBlock is called with it.
	mu           sync.Mutex
	pending      map[common.Hash]*pendingBlock
	blocks       map[common.Hash]*exchangedBlock // the blocks under assembly
	dirty        map[columnRef]struct{}          // columns to publish
	feedback     []feedback
	feedbackOf   map[peer.ID]int // the number of entries in feedback
	queuedBytes  int             // in received
	queuedByPeer map[peer.ID]queueUse

	queued bool // the last partial message is in the outbound queue of its peer; only used on the pubsub loop
}

type exchangedBlock struct {
	slot    uint64
	version clparams.StateVersion
	needed  []uint64
	// These fields are guarded by exchange.mu. The node requests missing cells when both are true.
	imported  bool // only set by runPending
	requested bool
}

// queueUse is what the messages of one peer use in the received queue.
type queueUse struct{ messages, bytes int }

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

func newExchange(ctx context.Context, beacon *clparams.BeaconChainConfig, currentSlot func() uint64) *exchange {
	maxBlobs := beacon.MaxBlobsPerBlockUpperBound()
	return &exchange{
		ctx:            ctx,
		beacon:         beacon,
		currentSlot:    currentSlot,
		maxBlobs:       maxBlobs,
		maxMessageSize: sidecarSize(int(maxBlobs), int(maxBlobs)),
		outbound:       newOutbound(),
		received:       make(chan cellMessage, maxQueuedMessages),
		wakePublisher:  make(chan struct{}, 1),
		wakePending:    make(chan struct{}, 1),
		pending:        make(map[common.Hash]*pendingBlock),
		blocks:         make(map[common.Hash]*exchangedBlock),
		dirty:          make(map[columnRef]struct{}),
		feedbackOf:     make(map[peer.ID]int),
		queuedByPeer:   make(map[peer.ID]queueUse),
	}
}

// sidecarSize is the size of an encoded sidecar: three offsets, a bitlist with one bit for each blob, the cells and the
// proofs.
func sidecarSize(blobs, cells int) int {
	return 3*4 + blobs/8 + 1 + cells*(cltypes.BytesPerCell+length.Bytes48)
}

// pubsubOptions returns the options that the pubsub given to start must have.
func (x *exchange) pubsubOptions() []pubsub.Option {
	return []pubsub.Option{
		pubsub.WithRawTracer(sendTracer{x}),
		pubsub.WithPartialMessagesExtension(x.extension()),
		pubsub.WithAppSpecificRpcInspector(inspectRPC),
	}
}

func (x *exchange) extension() *partialmessages.PartialMessagesExtension[*peerState] {
	slot := time.Duration(x.beacon.SecondsPerSlot) * time.Second
	return &partialmessages.PartialMessagesExtension[*peerState]{
		Logger:             slog.New(slog.DiscardHandler),
		OnIncomingRPC:      x.onIncomingRPC,
		OnEmitGossip:       x.onEmitGossip,
		GroupTTLByHeatbeat: int(2 * slot / p2p.GossipSubHeartbeatInterval),
	}
}

// start must be called before the node joins a topic with partial messages. Before that, pubsub only reports streams.
func (x *exchange) start(ps *pubsub.PubSub, node nodeFuncs) {
	x.publishPartial = func(topic string, groupID []byte, actions partialmessages.PublishActionsFn[*peerState]) error {
		return pubsub.PublishPartial(ps, topic, groupID, actions)
	}
	x.peerFeedback = ps.PeerFeedback
	x.peers = func() []peer.ID { return ps.ListPeers("") }
	x.run(node)
}

func (x *exchange) run(node nodeFuncs) {
	x.node = node
	x.assembler = newAssembler(x.ctx, node.complete, x.onReject, x.onProgress)
	go x.runPublisher()
	go x.runReceiver()
	go x.runPending()
}

func (x *exchange) knownBlock(root common.Hash) *exchangedBlock {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.blocks[root]
}

func (x *exchange) isRecent(slot uint64) bool { return isRecent(slot, x.currentSlot()) }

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
		// An unknown block can still be imported. Cells for a wrong slot fail the gossip rules later.
		if b := x.knownBlock(groupID.BeaconBlockRoot); b == nil || b.slot == groupID.Slot {
			x.peerState(peers, from).update(available, requests, time.Now())
			x.markColumn(columnRef{root: groupID.BeaconBlockRoot, column: column})
		}
	}
	if size := len(rpc.PartialMessage); size > x.maxMessageSize {
		x.addFeedback(topic, from, pubsub.PeerFeedbackInvalidMessage)
		return fmt.Errorf("partial sidecar has %d bytes, want at most %d", size, x.maxMessageSize)
	}
	if len(rpc.PartialMessage) > 0 && !x.enqueue(cellMessage{from: from, topic: topic, groupID: groupID, column: column, sidecar: rpc.PartialMessage}) {
		droppedMessagesCounter.Inc()
	}
	return nil
}

// peerState returns the state of the peer. State from an earlier outbound stream does not count: pubsub can keep it if
// the inbound stream closed first. But a peer can send messages before the new outbound stream is open.
func (x *exchange) peerState(peers peerStates, id peer.ID) *peerState {
	p, stream := peers[id], x.outbound.stream(id)
	if p == nil || p.stream != nil && p.stream != stream {
		p = &peerState{}
		peers[id] = p
	}
	p.stream = stream
	return p
}

// onEmitGossip runs on the pubsub loop when it chose new peers outside the mesh for gossip. Like full messages, only
// complete columns are announced to them. A peer that is not told now can be chosen again at a later heartbeat.
func (x *exchange) onEmitGossip(topic string, id []byte, gossipPeers []peer.ID, peers peerStates) {
	groupID, err := decodeGroupID(id)
	column, ok := columnOfTopic(topic)
	if err == nil && ok && x.assembler.isComplete(groupID.BeaconBlockRoot, column) {
		x.markColumn(columnRef{root: groupID.BeaconBlockRoot, column: column})
		return
	}
	for _, id := range gossipPeers {
		delete(peers, id)
	}
}

// enqueue returns false if the queue is full, or if the peer used its part of it.
func (x *exchange) enqueue(m cellMessage) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	size, use := len(m.sidecar), x.queuedByPeer[m.from]
	if len(x.received) == cap(x.received) || x.queuedBytes+size > maxQueuedBytes ||
		use.messages >= maxQueuedMessagesPerPeer || use.bytes+size > maxQueuedBytesPerPeer {
		return false
	}
	x.queuedBytes += size
	x.queuedByPeer[m.from] = queueUse{messages: use.messages + 1, bytes: use.bytes + size}
	x.received <- m // does not block: only enqueue sends, and it holds the lock
	return true
}

func (x *exchange) runReceiver() {
	for {
		select {
		case <-x.ctx.Done():
			return
		case m := <-x.received:
			x.dequeued(m)
			if err := x.receive(m); err != nil && !serviceintf.IsIgnore(err) {
				log.Debug("[partialcolumns] received invalid cells", "peer", m.from, "column", m.column, "err", err)
				x.addFeedback(m.topic, m.from, pubsub.PeerFeedbackInvalidMessage)
			}
		}
	}
}

func (x *exchange) dequeued(m cellMessage) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.queuedBytes -= len(m.sidecar)
	use := x.queuedByPeer[m.from]
	use.messages--
	use.bytes -= len(m.sidecar)
	x.queuedByPeer[m.from] = use
	if use == (queueUse{}) {
		delete(x.queuedByPeer, m.from)
	}
}

// receive hands the cells of a message to the assembler. It returns an error if the message breaks a gossip rule other
// than the KZG check. Cells of a block that is not under assembly or of a column that is not needed are dropped: the node
// did not request them.
func (x *exchange) receive(m cellMessage) error {
	root := m.groupID.BeaconBlockRoot
	b := x.knownBlock(root)
	if b == nil {
		return x.checkBlock(root)
	}
	if !slices.Contains(b.needed, m.column) {
		return nil
	}
	if topic, ok := x.node.topic(b.slot, m.column); !ok || topic != m.topic {
		return nil
	}
	sidecar := &cltypes.PartialDataColumnSidecar{}
	if err := decodeCanonicalSSZ(sidecar, m.sidecar, b.version); err != nil {
		return err
	}
	cells, err := x.node.cells(x.ctx, m.column, m.groupID, sidecar)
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

// checkBlock returns an error if peers must not send cells of the block.
func (x *exchange) checkBlock(root common.Hash) error {
	info, _, err := x.node.block(root)
	switch {
	case errors.Is(err, errUnknownBlock):
		return nil
	case err != nil:
		return err
	case info.commitments.Len() == 0:
		return errNoBlobs
	}
	return nil
}

func (x *exchange) onReject(source string, b *blockInfo, column uint64) {
	x.addColumnFeedback(b.slot, column, pubsub.PeerFeedbackInvalidMessage, source)
}

func (x *exchange) onProgress(b *blockInfo, column uint64, added int, sources []string) {
	usefulCellsCounter.AddInt(added)
	x.markColumn(columnRef{root: b.root, column: column})
	for _, source := range sources {
		x.node.useful(peer.ID(source))
	}
	x.addColumnFeedback(b.slot, column, pubsub.PeerFeedbackUsefulMessage, sources...)
}

func (x *exchange) addColumnFeedback(slot, column uint64, kind pubsub.PeerFeedbackKind, sources ...string) {
	if len(sources) == 0 {
		return
	}
	topic, ok := x.node.topic(slot, column)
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
	if len(x.feedback) == maxQueuedFeedback || x.feedbackOf[from] == maxQueuedFeedbackPerPeer {
		droppedFeedbackCounter.Inc()
		return
	}
	x.feedback = append(x.feedback, feedback{topic: topic, peer: from, kind: kind})
	x.feedbackOf[from]++
	wake(x.wakePublisher)
}

// markColumn publishes the column again, if its block is under assembly.
func (x *exchange) markColumn(ref columnRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.blocks[ref.root]; ok {
		x.dirty[ref] = struct{}{}
		wake(x.wakePublisher)
	}
}

// markBlock publishes all columns of the block again. The caller holds the lock.
func (x *exchange) markBlock(root common.Hash, b *exchangedBlock) {
	for _, column := range b.needed {
		x.dirty[columnRef{root: root, column: column}] = struct{}{}
	}
	wake(x.wakePublisher)
}

func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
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
			x.outbound.closeLost(x.peers)
			x.refresh()
		case <-x.wakePublisher:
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
	clear(x.feedbackOf)
	return dirty, feedback
}

// refresh publishes the columns of recent blocks again, for new mesh peers and repeated requests. It also looks at the
// pending blocks again.
func (x *exchange) refresh() {
	current := x.currentSlot()
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.pending) > 0 {
		wake(x.wakePending)
	}
	for root, b := range x.blocks {
		if isRecent(b.slot, current) {
			x.markBlock(root, b)
		}
	}
}

// publish sends each peer what it needs to know or requested about the column.
func (x *exchange) publish(ref columnRef) error {
	column, ok := x.assembler.snapshot(ref.root, ref.column)
	if !ok || !x.isRecent(column.slot) {
		return nil // the block was dropped or is too old, or the column is not needed
	}
	if column.missing > 0 && !x.requests(ref.root) {
		return nil // metadata always requests the missing cells
	}
	topic, ok := x.node.topic(column.slot, ref.column)
	if !ok {
		return nil
	}
	have := column.have()
	metadata, err := encodeMetadata(column.version, have)
	if err != nil {
		return err
	}
	groupID, err := encodeGroupID(ref.root, column.slot)
	if err != nil {
		return err
	}
	return x.publishPartial(topic, groupID, func(peers peerStates, requestsPartial func(peer.ID) bool) iter.Seq2[peer.ID, partialmessages.PublishAction] {
		return func(yield func(peer.ID, partialmessages.PublishAction) bool) {
			encoded := make(map[string][]byte)
			for id := range peers {
				p := x.peerState(peers, id)
				if p.stream == nil {
					continue
				}
				var cells bitfield.Bitlist
				if requestsPartial(id) {
					cells = p.wantedCells(column)
				}
				var message *outboundMessage
				if cells.Count() > 0 {
					message = x.outbound.reserve(id, metadata, sidecarSize(len(column.cells), int(cells.Count())))
				}
				action := partialmessages.PublishAction{EncodedPartsMetadata: metadata}
				if message == nil {
					cells = nil // above a limit, the next refresh tries again
				} else {
					// Always with the metadata: Lighthouse can drop cells of a peer whose metadata it does not know.
					sidecar, ok := encoded[string(cells)]
					if !ok {
						if sidecar, action.Err = column.encodeCells(cells); action.Err == nil {
							encoded[string(cells)] = sidecar
						}
					}
					action.EncodedPartialMessage = sidecar
				}
				if message == nil && !p.needsMetadata(column, have, time.Now()) {
					continue
				}
				x.queued = false
				next := yield(id, action)
				if x.queued {
					p.delivered(have, cells, message, time.Now())
					sentCellsCounter.AddInt(int(cells.Count()))
				} else if message != nil { // the outbound queue was full, and the next refresh tries again
					x.outbound.remove(id, metadata)
				}
				if !next {
					return
				}
			}
		}
	})
}

func encodeGroupID(root common.Hash, slot uint64) ([]byte, error) {
	groupID := cltypes.NewPartialDataColumnGroupID(clparams.GloasVersion)
	groupID.BeaconBlockRoot, groupID.Slot = root, slot
	return groupID.EncodeSSZ([]byte{groupIDVersion})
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

// inspectRPC cuts a group ID that is too long, before pubsub stores it. It stays invalid. A peer could fill the memory with
// long ones, because pubsub keeps the group ID also after an error. It can run before start.
func inspectRPC(_ peer.ID, rpc *pubsub.RPC) error {
	if id := rpc.GetPartial().GetGroupID(); len(id) > groupIDLength {
		rpc.Partial.GroupID = slices.Clone(id[:groupIDLength+1])
	}
	return nil
}

// sendTracer tells the exchange which partial messages enter and leave the outbound queues, and when a stream to a peer
// opens or closes.
type sendTracer struct{ *exchange }

// SendRPC runs on the pubsub loop for partial messages, before the loop of publish continues.
func (t sendTracer) SendRPC(rpc *pubsub.RPC, _ peer.ID) {
	if rpc.Partial != nil {
		t.queued = true
	}
}

// SendRPCCompleted runs on the goroutine that writes to the peer. It can run before SendRPC for the same RPC.
func (t sendTracer) SendRPCCompleted(rpc *pubsub.RPC, p peer.ID, _ time.Duration) {
	if metadata := rpc.GetPartial().GetPartsMetadata(); len(metadata) > 0 {
		t.outbound.remove(p, metadata)
	}
}

func (t sendTracer) OnNewOutboundStream(p peer.ID, _ protocol.ID) { t.outbound.open(p) }
func (t sendTracer) OnClosedOutboundStream(p peer.ID)             { t.outbound.close(p) }

func (sendTracer) Join(string)                           {}
func (sendTracer) Leave(string)                          {}
func (sendTracer) Graft(peer.ID, string)                 {}
func (sendTracer) Prune(peer.ID, string)                 {}
func (sendTracer) ValidateMessage(*pubsub.Message)       {}
func (sendTracer) DeliverMessage(*pubsub.Message)        {}
func (sendTracer) RejectMessage(*pubsub.Message, string) {}
func (sendTracer) DuplicateMessage(*pubsub.Message)      {}
func (sendTracer) ThrottlePeer(peer.ID)                  {}
func (sendTracer) RecvRPC(*pubsub.RPC)                   {}
func (sendTracer) DropRPC(*pubsub.RPC, peer.ID)          {}
func (sendTracer) UndeliverableMessage(*pubsub.Message)  {}
