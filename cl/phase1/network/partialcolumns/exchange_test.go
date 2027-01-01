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
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p-pubsub/partialmessages"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/common"
)

const (
	testSlot  = 10
	testBlobs = 3
)

var invalidRoot = common.Hash{0xff}

func init() {
	clparams.InitGlobalStaticConfig(&clparams.MainnetBeaconConfig)
}

func testTopic(column uint64) string {
	return fmt.Sprintf("/eth2/01020304/data_column_sidecar_%d/ssz_snappy", column)
}

// testNetwork connects nodes that run the partial message extension of pubsub without a transport. Use it in a synctest
// bubble.
type testNetwork struct {
	t     *testing.T
	slot  atomic.Uint64
	nodes map[peer.ID]*testNode

	mu   sync.Mutex
	sent []string // cell messages, as "from>to column:blobs"
}

func (n *testNetwork) sentCells() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.sent)
}

// lostPeer is a peer that pubsub no longer has, but whose stream it did not report as closed.
const lostPeer = peer.ID("lost")

// testNode is an exchange with its own pubsub loop.
type testNode struct {
	*exchange
	id      peer.ID
	network *testNetwork
	ext     *partialmessages.PartialMessagesExtension[*peerState]
	loop    chan func()

	// The exchange can read the blocks at every refresh, so tests change them later only with run.
	imported  map[common.Hash]blockInfo
	published map[common.Hash]blockInfo // by the node itself, before the import
	completed []uint64
	feedback  []string
	useful    []peer.ID

	// Only used on the loop.
	mesh     []peer.ID
	plain    map[peer.ID]bool // peers that do not request partial messages
	full     bool             // the outbound queues are full
	stalled  []*pubsub.RPC    // if not nil, messages stay in the outbound queues
	lose     func(to peer.ID, rpc *pb.PartialMessagesExtension) bool
	metadata int // messages without cells that were sent
}

// wait lets the nodes work for the duration, and then until they are idle.
func wait(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func newTestNetwork(t *testing.T) *testNetwork {
	n := &testNetwork{t: t, nodes: make(map[peer.ID]*testNode)}
	n.slot.Store(testSlot)
	return n
}

func (n *testNetwork) add(id peer.ID, columns ...uint64) *testNode {
	node := &testNode{
		id:       id,
		network:  n,
		loop:     make(chan func(), 10_000),
		imported: map[common.Hash]blockInfo{testRoot: testBlock(testRoot, testSlot, testBlobs, columns...)},
		plain:    make(map[peer.ID]bool),
	}
	node.exchange = newExchange(n.t.Context(), &clparams.MainnetBeaconConfig, n.slot.Load)
	node.ext = node.extension()
	require.NoError(n.t, node.ext.Init(node))
	node.publishPartial = func(topic string, groupID []byte, actions partialmessages.PublishActionsFn[*peerState]) error {
		var err error // not a named result: run can return before the loop sets it
		if !node.run(func() { err = node.ext.PublishPartial(topic, groupID, actions) }) {
			return node.ctx.Err()
		}
		return err
	}
	node.peerFeedback = func(topic string, from peer.ID, kind pubsub.PeerFeedbackKind) error {
		node.sync()
		column, _ := columnOfTopic(topic)
		node.feedback = append(node.feedback, fmt.Sprintf("%s %d %s", string(from), column, map[pubsub.PeerFeedbackKind]string{
			pubsub.PeerFeedbackUsefulMessage: "useful", pubsub.PeerFeedbackInvalidMessage: "invalid",
		}[kind]))
		return nil
	}
	node.peers = func() []peer.ID {
		node.sync()
		node.outbound.mu.Lock()
		defer node.outbound.mu.Unlock()
		peers := slices.Collect(maps.Keys(node.outbound.streams))
		return slices.DeleteFunc(peers, func(id peer.ID) bool { return id == lostPeer })
	}
	go func() {
		for {
			select {
			case f := <-node.loop:
				f()
			case <-node.ctx.Done():
				return
			}
		}
	}()
	node.exchange.run(nodeFuncs{
		block: func(root common.Hash) (blockInfo, bool, error) {
			node.sync() // blocks if this is called on the loop
			if root == invalidRoot {
				return blockInfo{}, false, errors.New("the block is invalid")
			}
			if info, ok := node.imported[root]; ok {
				return info, true, nil
			}
			if info, ok := node.published[root]; ok {
				return info, false, nil
			}
			return blockInfo{}, false, errUnknownBlock
		},
		topic: func(slot, column uint64) (string, bool) {
			node.sync()
			return testTopic(column), slot == testSlot && slices.Contains(columns, column)
		},
		cells: testPrepare(testBlobs),
		complete: func(_ context.Context, columns []*cltypes.DataColumnSidecar) error {
			for _, c := range columns {
				node.completed = append(node.completed, c.Index)
			}
			return nil
		},
		useful: func(id peer.ID) {
			node.sync()
			node.useful = append(node.useful, id)
		},
	})
	node.assembler.verify = func(cells []das.PartialCell, _ *solid.ListSSZ[*cltypes.KZGCommitment]) error {
		for _, c := range cells {
			if *c.Cell != *testCell(c.Column, c.Blob).Cell {
				return errors.New("invalid cell")
			}
		}
		return nil
	}
	n.nodes[id] = node
	return node
}

// importBlock tells the node that a block is imported and that the execution client has no blobs of it.
func (n *testNode) importBlock(root common.Hash) {
	slot := cmp.Or(n.imported[root].slot, testSlot)
	n.addBlock(root, slot)
	n.requestColumns(root, slot)
	synctest.Wait()
}

// offer gives the node a full column.
func (n *testNode) offer(sidecar *cltypes.DataColumnSidecar) {
	n.offerColumn(sidecar)
	synctest.Wait()
}

// testPrepare does what the data column service does for a partial sidecar without KZG.
func testPrepare(blobs int) func(context.Context, uint64, *cltypes.PartialDataColumnGroupID, *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error) {
	return func(_ context.Context, column uint64, groupID *cltypes.PartialDataColumnGroupID, sidecar *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error) {
		if groupID.Slot != testSlot {
			return nil, errors.New("wrong slot")
		}
		present := sidecar.CellsPresentBitmap.GetOnIndices()
		if sidecar.CellsPresentBitmap.Bits() != blobs || len(present) == 0 || sidecar.PartialColumn.Len() != len(present) || sidecar.KzgProofs.Len() != len(present) {
			return nil, errors.New("wrong number of cells")
		}
		var cells []das.PartialCell
		for i, blob := range present {
			cells = append(cells, das.PartialCell{Column: column, Blob: blob, Cell: sidecar.PartialColumn.Get(i), Proof: sidecar.KzgProofs.Get(i)})
		}
		return cells, nil
	}
}

func (n *testNetwork) connect(a, b *testNode) {
	for _, pair := range [][2]*testNode{{a, b}, {b, a}} {
		pair[0].openStream(pair[1].id)
	}
}

// openStream opens an outbound stream to the peer and adds it to the mesh.
func (n *testNode) openStream(id peer.ID) {
	n.run(func() {
		n.mesh = append(n.mesh, id)
		sendTracer{n.exchange}.OnNewOutboundStream(id, "")
	})
}

func (n *testNode) closeStream(id peer.ID) {
	n.run(func() {
		n.mesh = slices.DeleteFunc(n.mesh, func(other peer.ID) bool { return other == id })
		sendTracer{n.exchange}.OnClosedOutboundStream(id)
	})
}

// run runs f on the loop of the node. It returns false if the node stopped.
func (n *testNode) run(f func()) bool {
	done := make(chan struct{})
	n.loop <- func() { f(); close(done) }
	select {
	case <-done:
		return true
	case <-n.ctx.Done():
		return false
	}
}

func (n *testNode) sync() { n.run(func() {}) }

// SendRPC implements partialmessages.Router. Like pubsub, it runs on the loop.
func (n *testNode) SendRPC(to peer.ID, rpc *pb.PartialMessagesExtension, _ bool) {
	tracer := sendTracer{n.exchange}
	traced := &pubsub.RPC{RPC: pb.RPC{Partial: rpc}}
	if n.full {
		tracer.SendRPC(&pubsub.RPC{}, to) // the control messages of the RPC still fit
		tracer.DropRPC(traced, to)
		return
	}
	if n.stalled != nil {
		n.stalled = append(n.stalled, traced)
	} else {
		tracer.SendRPCCompleted(traced, to, 0) // the peer can get the message before SendRPC
	}
	tracer.SendRPC(traced, to)
	if len(rpc.PartialMessage) == 0 {
		n.metadata++
	} else {
		sidecar := cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion)
		if !assert.NoError(n.network.t, decodeCanonicalSSZ(sidecar, rpc.PartialMessage, clparams.GloasVersion)) {
			return // this is not the goroutine of the test
		}
		column, _ := columnOfTopic(rpc.GetTopicID())
		n.network.mu.Lock()
		n.network.sent = append(n.network.sent, fmt.Sprintf("%s>%s %d:%v", string(n.id), string(to), column, sidecar.CellsPresentBitmap.GetOnIndices()))
		n.network.mu.Unlock()
	}
	receiver, ok := n.network.nodes[to]
	if !ok || n.lose != nil && n.lose(to, rpc) {
		return
	}
	receiver.loop <- func() { _ = receiver.ext.HandleRPC(n.id, rpc) }
}

func (n *testNode) MeshPeers(string) iter.Seq[peer.ID]            { return slices.Values(n.mesh) }
func (n *testNode) PeerRequestsPartial(id peer.ID, _ string) bool { return !n.plain[id] }
func (n *testNode) PartialMessagesEnabledForTopic(topic string) bool {
	return strings.HasPrefix(topic, "/eth2/")
}

// receiveFrom handles a message as if a peer without a node had sent it.
func (n *testNode) receiveFrom(from peer.ID, topic string, groupID, metadata, sidecar []byte) (err error) {
	n.run(func() {
		err = n.ext.HandleRPC(from, &pb.PartialMessagesExtension{TopicID: &topic, GroupID: groupID, PartsMetadata: metadata, PartialMessage: sidecar})
	})
	synctest.Wait()
	return err
}

func (n *testNode) state(column uint64, id peer.ID) (state *peerState) {
	n.run(func() {
		assert.NoError(n.network.t, n.ext.PublishPartial(testTopic(column), testGroupID, func(peers peerStates, _ func(peer.ID) bool) iter.Seq2[peer.ID, partialmessages.PublishAction] {
			state = peers[id]
			return func(func(peer.ID, partialmessages.PublishAction) bool) {}
		}))
	})
	return state
}

// told reports whether the node sent the peer its metadata for the column.
func (n *testNode) told(column uint64, id peer.ID) (told bool) {
	state := n.state(column, id)
	n.run(func() { told = state != nil && state.told != nil })
	return told
}

func (n *testNode) queuedBytes() int {
	n.outbound.mu.Lock()
	defer n.outbound.mu.Unlock()
	return n.outbound.bytes
}

var testGroupID = groupIDOf(testRoot, testSlot)

func groupIDOf(root common.Hash, slot uint64) []byte {
	id, err := encodeGroupID(root, slot)
	if err != nil {
		panic(err)
	}
	return id
}

func testColumn(column uint64) *cltypes.DataColumnSidecar {
	sidecar := testSidecar(column, testBlobs, testBlobs)
	sidecar.Slot = testSlot
	sidecar.BeaconBlockRoot = testRoot
	return sidecar
}

func bits(blobs uint64, on ...uint64) bitfield.Bitlist {
	list := bitfield.NewBitlist(blobs)
	for _, blob := range on {
		list.SetBitAt(blob, true)
	}
	return list
}

func encodeTestMetadata(t *testing.T, available, requests bitfield.Bitlist) []byte {
	metadata := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	metadata.Available, metadata.Requests = toBitList(available), toBitList(requests)
	encoded, err := metadata.EncodeSSZ(nil)
	require.NoError(t, err)
	return encoded
}

func encodeTestCells(t *testing.T, cells ...das.PartialCell) []byte {
	column := &columnSnapshot{version: clparams.GloasVersion, cells: make([]*cltypes.Cell, testBlobs), proofs: make([]*cltypes.KZGProof, testBlobs)}
	for _, c := range cells {
		column.cells[c.Blob], column.proofs[c.Blob] = c.Cell, c.Proof
	}
	encoded, err := column.encodeCells(column.have())
	require.NoError(t, err)
	return encoded
}

func TestExchangeSpreadsColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b, c := n.add("a", 1, 2), n.add("b", 1, 2), n.add("c", 1, 2)
		n.connect(a, b)
		n.connect(b, c)
		for _, node := range []*testNode{a, b, c} {
			node.importBlock(testRoot)
		}
		synctest.Wait()
		require.Empty(t, n.sentCells())

		a.offer(testColumn(1))
		c.offer(testColumn(2))
		synctest.Wait()
		sent := []string{"a>b 1:[0 1 2]", "b>c 1:[0 1 2]", "c>b 2:[0 1 2]", "b>a 2:[0 1 2]"}
		require.ElementsMatch(t, sent, n.sentCells(), "without waiting for a refresh")
		wait(10 * time.Second)
		require.ElementsMatch(t, sent, n.sentCells(), "each cell is sent once")
		require.Equal(t, []uint64{2}, a.completed)
		require.ElementsMatch(t, []uint64{1, 2}, b.completed)
		require.Equal(t, []uint64{1}, c.completed)
		require.ElementsMatch(t, []string{"a 1 useful", "c 2 useful"}, b.feedback)
		require.Equal(t, []string{"b 1 useful"}, c.feedback)
	})
}

func TestExchangeCombinesCellsOfPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		require.NoError(t, a.assembler.addCells("x", testRoot, []das.PartialCell{testCell(1, 0)}))
		require.NoError(t, b.assembler.addCells("y", testRoot, []das.PartialCell{testCell(1, 1), testCell(1, 2)}))
		synctest.Wait()
		require.ElementsMatch(t, []string{"a>b 1:[0]", "b>a 1:[1 2]"}, n.sentCells())
		require.Equal(t, []uint64{1}, a.completed)
		require.Equal(t, []uint64{1}, b.completed)
	})
}

func TestExchangeSendsOnlyRequestedCells(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		delete(b.imported, testRoot)
		a.importBlock(testRoot)
		synctest.Wait()
		require.Equal(t, 1, a.metadata)
		a.offer(testColumn(1))
		b.importBlock(testRoot)
		wait(5 * time.Second)
		require.Empty(t, n.sentCells(), "b does not know the block, so it did not request cells")
		require.Equal(t, 2, a.metadata, "a complete column is announced once")

		b.run(func() { b.imported[testRoot] = testBlock(testRoot, testSlot, testBlobs, 1) })
		wait(refreshInterval)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells(), "the node tries again, for example after it synced")
	})
}

func TestExchangeWithoutPartialRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		a.plain["b"] = true
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		require.Empty(t, n.sentCells(), "b gets full messages")
		require.NotZero(t, a.metadata)
		require.Nil(t, a.state(1, "b").sent)
	})
}

func TestExchangeSendsPeersDifferentCells(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1)
		for _, id := range []peer.ID{"b", "c", "d"} {
			a.openStream(id)
		}
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3, 0), bits(3, 0, 1, 2)), nil))
		require.NoError(t, a.receiveFrom("c", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3), bits(3, 0)), nil))
		require.NoError(t, a.receiveFrom("d", testTopic(1), testGroupID, encodeTestMetadata(t, bits(4), bits(4, 0, 1, 2, 3)), nil))
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		synctest.Wait()
		require.ElementsMatch(t, []string{"a>b 1:[1 2]", "a>c 1:[0]"}, n.sentCells())
	})
}

func TestExchangeRepeatsLostRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		lost := 0
		b.lose = func(peer.ID, *pb.PartialMessagesExtension) bool { lost++; return lost <= 2 }
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		wait(5500 * time.Millisecond)
		require.Equal(t, 3, b.metadata, "repeated after 1 second, then every 3 seconds")
		a.offer(testColumn(1))
		synctest.Wait()
		require.Equal(t, []uint64{1}, b.completed)
	})
}

// TestExchangeAnswersOffer covers a peer that forgot the requests of the node, as Lighthouse does.
func TestExchangeAnswersOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		b := n.add("b", 1)
		b.openStream("a")
		b.importBlock(testRoot)
		wait(1500 * time.Millisecond)
		before := b.metadata
		wait(1200 * time.Millisecond)
		require.Equal(t, before, b.metadata)
		require.NoError(t, b.receiveFrom("a", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3, 0), bits(3, 0, 1, 2)), nil))
		require.Equal(t, before+1, b.metadata, "at once, because the last request is old")
		require.NoError(t, b.receiveFrom("a", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3, 0, 1), bits(3, 0, 1, 2)), nil))
		require.Equal(t, before+1, b.metadata)
	})
}

func TestExchangeSendsLostCellsAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.lose = func(_ peer.ID, rpc *pb.PartialMessagesExtension) bool { return len(rpc.PartialMessage) > 0 }
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		require.Len(t, n.sentCells(), 1)
		wait(20 * time.Second)
		require.Len(t, n.sentCells(), 1+maxResends)
		require.Empty(t, b.completed)
	})
}

func TestExchangeRetriesWhenOutboundQueueWasFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		wait(refreshInterval / 2)
		a.run(func() { a.full = true })
		a.offer(testColumn(1))
		synctest.Wait()
		require.Empty(t, n.sentCells())
		require.Zero(t, a.queuedBytes())
		a.run(func() { a.full = false })
		wait(refreshInterval / 2)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())
		require.Equal(t, []uint64{1}, b.completed)
	})
}

func TestExchangeDoesNotResendQueuedCells(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.run(func() { a.stalled = []*pubsub.RPC{} })
		a.lose = func(_ peer.ID, rpc *pb.PartialMessagesExtension) bool { return len(rpc.PartialMessage) > 0 }
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		wait(10 * time.Second)
		require.Len(t, n.sentCells(), 1)
		require.Positive(t, a.queuedBytes())

		a.run(func() {
			for _, rpc := range a.stalled {
				sendTracer{a.exchange}.SendRPCCompleted(rpc, "b", 0)
			}
			a.stalled = nil
		})
		require.Zero(t, a.queuedBytes())
		// b requests the cells every 3 seconds.
		wait(resendAfter - 1)
		require.Len(t, n.sentCells(), 1, "the peer can still be reading the cells")
		wait(4 * time.Second)
		require.Len(t, n.sentCells(), 2)
	})
}

// The first message was lost long ago. Another message to the same peer still waits in its queue.
func TestExchangeResendsCellsWhileOthersAreQueued(t *testing.T) {
	for _, lost := range []uint64{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			n := newTestNetwork(t)
			a := n.add("a", 1, 2)
			a.openStream("b")
			a.importBlock(testRoot)
			a.run(func() { a.stalled = []*pubsub.RPC{} })
			request := encodeTestMetadata(t, bits(testBlobs), bits(testBlobs, 0, 1, 2))
			for _, column := range []uint64{1, 2} {
				a.offer(testColumn(column))
				require.NoError(t, a.receiveFrom("b", testTopic(column), testGroupID, request, nil))
			}
			sent := n.sentCells()
			require.Equal(t, []string{"a>b 1:[0 1 2]", "a>b 2:[0 1 2]"}, sent)
			a.run(func() {
				for _, rpc := range a.stalled {
					if rpc.Partial.GetTopicID() == testTopic(lost) {
						sendTracer{a.exchange}.SendRPCCompleted(rpc, "b", 0)
					}
				}
			})
			wait(resendAfter)
			for _, column := range []uint64{1, 2} {
				require.NoError(t, a.receiveFrom("b", testTopic(column), testGroupID, request, nil))
			}
			require.Equal(t, append(sent, sent[lost-1]), n.sentCells())
		})
	}
}

func TestExchangeResendsLostColumnsTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1, 2, 3), n.add("b", 1, 2, 3)
		n.connect(a, b)
		a.lose = func(_ peer.ID, rpc *pb.PartialMessagesExtension) bool { return len(rpc.PartialMessage) > 0 }
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		for column := range uint64(3) {
			a.offer(testColumn(column + 1))
		}
		sent := []string{"a>b 1:[0 1 2]", "a>b 2:[0 1 2]", "a>b 3:[0 1 2]"}
		require.ElementsMatch(t, sent, n.sentCells())
		wait(repeatInterval + refreshInterval)
		require.ElementsMatch(t, slices.Concat(sent, sent), n.sentCells(), "a resend does not delay the ones of other columns")
	})
}

func TestExchangeLimitsQueuedCells(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		a.openStream("stalled")
		other := []byte{1}
		require.NotNil(t, a.outbound.reserve("b", other, maxOutboundBytesPerPeer))
		before := a.metadata
		a.offer(testColumn(1))
		require.Empty(t, n.sentCells())
		require.Equal(t, before+2, a.metadata, "both peers are told that the column is complete")
		require.Empty(t, a.state(1, "b").sent)

		a.outbound.remove("b", other)
		wait(refreshInterval)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())
		require.Equal(t, []uint64{1}, b.completed)
	})
}

func TestExchangeForgetsStateOfClosedStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		require.True(t, a.told(1, "b"))

		// pubsub keeps the state if the inbound stream closed first.
		before := a.metadata
		a.closeStream("b")
		a.openStream("b")
		wait(refreshInterval)
		require.Equal(t, before+1, a.metadata, "b is told again")
		require.Len(t, n.sentCells(), 1)
	})
}

func TestExchangeKeepsRequestFromBeforeStreamOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1)
		a.openStream("b")
		a.importBlock(testRoot)
		a.closeStream("b")
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3), bits(3, 0, 1, 2)), nil))
		a.offer(testColumn(1))
		wait(refreshInterval)
		require.Empty(t, n.sentCells())
		a.openStream("b")
		wait(refreshInterval)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())
	})
}

func TestExchangeSendsAllCellsAfterPeerDroppedBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		n.connect(a, b)
		a.importBlock(testRoot)
		b.importBlock(testRoot)
		require.NoError(t, b.assembler.addCells("x", testRoot, []das.PartialCell{testCell(1, 0)}))
		synctest.Wait()
		require.Equal(t, []string{"b>a 1:[0]"}, n.sentCells())
		// Other blocks took its place.
		delete(b.blocks, testRoot)
		delete(b.assembler.blocks, testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		synctest.Wait()
		require.Equal(t, []uint64{1}, b.completed)
	})
}

func TestExchangeKeepsRequestUntilImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1)
		a.openStream("b")
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, encodeTestMetadata(t, bits(3), bits(3, 0, 1, 2)), nil))
		slot := time.Duration(a.beacon.SecondsPerSlot) * time.Second
		for range 2 * slot / p2p.GossipSubHeartbeatInterval {
			a.run(a.ext.Heartbeat)
		}
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		synctest.Wait()
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())
	})
}

func TestExchangeTellsNewMeshPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1), n.add("b", 1)
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		b.importBlock(testRoot)
		synctest.Wait()
		n.connect(a, b)
		wait(refreshInterval)
		require.Equal(t, []uint64{1}, b.completed)
	})
}

func TestExchangeGossipsCompleteColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1, 2)
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		require.NoError(t, a.assembler.addCells("x", testRoot, []das.PartialCell{testCell(2, 0)}))
		a.run(func() { sendTracer{a.exchange}.OnNewOutboundStream("b", "") })
		synctest.Wait()
		for _, column := range []uint64{1, 2} {
			a.run(func() { a.ext.EmitGossip(testTopic(column), []peer.ID{"b"}) })
		}
		synctest.Wait()
		require.Equal(t, bits(3, 0, 1, 2), a.state(1, "b").told, "without waiting for a refresh")
		wait(refreshInterval)
		require.Nil(t, a.state(2, "b"), "an incomplete column is not announced")
	})
}

// addNewerBlocks adds so many blocks that the assembler drops the others.
func (n *testNode) addNewerBlocks() {
	for i := range byte(maxBlocks) {
		root := common.Hash{i + 2}
		n.imported[root] = testBlock(root, testSlot+1, testBlobs, 1)
		n.importBlock(root)
	}
}

func TestExchangeRejectsConflictWithoutBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		a.importBlock(testRoot)
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, encodeTestCells(t, testCell(1, 0))))
		a.assembler.mu.Lock()
		a.assembler.blocks[testRoot].budget = 0
		a.assembler.mu.Unlock()
		require.NoError(t, a.receiveFrom("c", testTopic(1), testGroupID, nil, encodeTestCells(t, badCell(1, 0))))
		require.Equal(t, []string{"b 1 useful", "c 1 invalid"}, a.feedback)
	})
}

func TestExchangeRejectsInvalidMessages(t *testing.T) {
	metadata := encodeTestMetadata(t, bits(3), bits(3, 0, 1, 2))
	cells := encodeTestCells(t, testCell(1, 0))
	gap := slices.Insert(slices.Clone(metadata), 8, 0)
	gap[0]++
	gap[4]++
	otherVersion := slices.Concat([]byte{2}, testGroupID[1:])
	tooManyBlobs := clparams.MainnetBeaconConfig.MaxBlobsPerBlockUpperBound() + 1
	for name, test := range map[string]struct {
		groupID, metadata, sidecar []byte
		topic                      string
		invalid, useful            bool
	}{
		"valid":                    {groupID: testGroupID, metadata: metadata, sidecar: cells, useful: true},
		"unknown group version":    {groupID: otherVersion, metadata: []byte{1}, sidecar: []byte{1}},
		"no group ID":              {metadata: metadata, invalid: true},
		"short group ID":           {groupID: testGroupID[:40], metadata: metadata, invalid: true},
		"old slot":                 {groupID: groupIDOf(testRoot, testSlot-2), metadata: []byte{1}},
		"future slot":              {groupID: groupIDOf(testRoot, testSlot+2), metadata: []byte{1}},
		"malformed metadata":       {groupID: testGroupID, metadata: []byte{1}, invalid: true},
		"metadata with a gap":      {groupID: testGroupID, metadata: gap, invalid: true},
		"metadata without blobs":   {groupID: testGroupID, metadata: encodeTestMetadata(t, bits(0), bits(0)), invalid: true},
		"metadata with two sizes":  {groupID: testGroupID, metadata: encodeTestMetadata(t, bits(3), bits(4)), invalid: true},
		"metadata above the limit": {groupID: testGroupID, metadata: encodeTestMetadata(t, bits(tooManyBlobs), bits(tooManyBlobs)), invalid: true},
		"malformed sidecar":        {groupID: testGroupID, sidecar: cells[:100], invalid: true},
		"sidecar above the limit":  {groupID: groupIDOf(common.Hash{9}, testSlot), sidecar: make([]byte, sidecarSize(int(tooManyBlobs)-1, int(tooManyBlobs)-1)+1), invalid: true},
		"sidecar at the limit":     {groupID: groupIDOf(common.Hash{9}, testSlot), sidecar: make([]byte, sidecarSize(int(tooManyBlobs)-1, int(tooManyBlobs)-1))},
		"trailing bytes":           {groupID: testGroupID, sidecar: append(slices.Clone(cells), 0), invalid: true},
		"no cells":                 {groupID: testGroupID, sidecar: encodeTestCells(t), invalid: true},
		"invalid cell":             {groupID: testGroupID, sidecar: encodeTestCells(t, badCell(1, 0)), invalid: true},
		"all of another slot":      {groupID: groupIDOf(testRoot, testSlot+1), metadata: metadata, sidecar: cells, invalid: true},
		"slot of another block":    {groupID: groupIDOf(testRoot, testSlot+1), sidecar: cells, invalid: true},
		"unknown block":            {groupID: groupIDOf(common.Hash{9}, testSlot), sidecar: cells[:100]},
		"invalid block":            {groupID: groupIDOf(invalidRoot, testSlot), sidecar: cells, invalid: true},
		"column not needed":        {groupID: testGroupID, sidecar: cells[:100], topic: testTopic(5)},
		"topic of another fork":    {groupID: testGroupID, sidecar: cells[:100], topic: "/eth2/05060708/data_column_sidecar_1/ssz_snappy"},
		"not a column topic":       {groupID: testGroupID, metadata: []byte{1}, topic: "/eth2/01020304/beacon_block/ssz_snappy"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := newTestNetwork(t).add("a", 1, 5)
				a.imported[testRoot] = testBlock(testRoot, testSlot, testBlobs, 1)
				a.importBlock(testRoot)
				topic := cmp.Or(test.topic, testTopic(1))
				_ = a.receiveFrom("b", topic, test.groupID, test.metadata, test.sidecar)
				switch {
				case test.invalid:
					require.Equal(t, []string{"b 1 invalid"}, a.feedback)
				case test.useful:
					require.Equal(t, []string{"b 1 useful"}, a.feedback)
				default:
					require.Empty(t, a.feedback)
				}
			})
		})
	}
}

func TestExchangeIgnoresCellsWhenServiceDoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		a.node.cells = func(context.Context, uint64, *cltypes.PartialDataColumnGroupID, *cltypes.PartialDataColumnSidecar) ([]das.PartialCell, error) {
			return nil, synced_data.ErrNotSynced
		}
		a.importBlock(testRoot)
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, encodeTestCells(t, testCell(1, 0))))
		require.Empty(t, a.feedback)
	})
}

func TestExchangeRejectsCopyThatDiffersOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, encodeTestCells(t, badCell(1, 0))))
		require.Equal(t, []string{"b 1 invalid"}, a.feedback)
	})
}

func TestExchangeCellsDoNotAddBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		cells := encodeTestCells(t, testCells(1, testBlobs)...)
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, cells))
		require.Empty(t, a.blocks, "the import event did not come yet")
		require.Empty(t, a.feedback)

		a.addBlock(testRoot, testSlot)
		synctest.Wait()
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, cells))
		require.Equal(t, []uint64{1}, a.completed, "the node did not request the cells yet, but they are valid")
		require.Equal(t, []peer.ID{"b"}, a.useful)
	})
}

func TestExchangeWaitsForExecutionClient(t *testing.T) {
	for name, test := range map[string]struct {
		news func(*testNode) // 100 ms after the import
		want time.Duration   // when the node starts to request columns
	}{
		"no result":            {func(*testNode) {}, requestDelay},
		"import twice":         {func(a *testNode) { a.addBlock(testRoot, testSlot) }, requestDelay},
		"result":               {func(a *testNode) { a.requestColumns(testRoot, testSlot) }, 100 * time.Millisecond},
		"one column":           {func(a *testNode) { a.offer(testColumn(1)) }, requestDelay},
		"columns, then result": {func(a *testNode) { a.offer(testColumn(1)); a.requestColumns(testRoot, testSlot) }, 100 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := newTestNetwork(t).add("a", 1, 2)
				a.openStream("b")
				start := time.Now()
				a.addBlock(testRoot, testSlot)
				wait(100*time.Millisecond - 1)
				require.False(t, a.told(2, "b"))
				wait(1)
				test.news(a)
				synctest.Wait()
				if test.want > time.Since(start) {
					wait(test.want - time.Since(start) - 1)
					require.False(t, a.told(2, "b"))
					wait(1)
				}
				require.True(t, a.told(2, "b"))
				require.Empty(t, a.pending)
			})
		})
	}
}

func TestExchangeClosesStreamOfLostPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		for _, id := range []peer.ID{"b", lostPeer} {
			a.openStream(id)
			require.NotNil(t, a.outbound.reserve(id, []byte{1}, 10))
		}
		wait(refreshInterval)
		require.NotNil(t, a.outbound.stream("b"))
		require.Nil(t, a.outbound.stream(lostPeer))
		require.Equal(t, 10, a.outbound.bytes)
	})
}

func TestExchangeRequestsNothingWithAllColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1, 2), n.add("b", 1, 2)
		n.connect(a, b)
		for _, node := range []*testNode{a, b} {
			node.addBlock(testRoot, testSlot)
			node.offer(testColumn(1))
			node.offer(testColumn(2))
			node.requestColumns(testRoot, testSlot)
		}
		wait(5 * time.Second)
		require.Empty(t, n.sentCells())
		require.Equal(t, 2, a.metadata, "one for each column")
	})
}

func TestExchangeWaitsForImportEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1, 2)
		a.imported[testRoot] = testBlock(testRoot, testSlot, testBlobs, 1)
		a.offer(testColumn(1))
		a.offer(testColumn(2))
		a.requestColumns(testRoot, testSlot)
		wait(2 * refreshInterval)
		require.Empty(t, a.blocks)

		// The import raised the custody.
		a.run(func() { a.imported[testRoot] = testBlock(testRoot, testSlot, testBlobs, 1, 2) })
		a.addBlock(testRoot, testSlot)
		synctest.Wait()
		require.Equal(t, []uint64{1, 2}, a.blocks[testRoot].needed)
		require.True(t, a.requests(testRoot))
		require.True(t, a.assembler.isComplete(testRoot, 1))
		require.True(t, a.assembler.isComplete(testRoot, 2))
		require.Empty(t, a.pending)
	})
}

func TestExchangeServesOwnBlockBeforeImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1, 2), n.add("b", 1, 2)
		n.connect(a, b)
		block := a.imported[testRoot]
		delete(a.imported, testRoot)
		b.importBlock(testRoot)
		a.offer(testColumn(1))
		require.Empty(t, n.sentCells(), "the node does not know the block")

		a.run(func() { a.published = map[common.Hash]blockInfo{testRoot: block} })
		wait(refreshInterval)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())
		wait(2 * requestDelay)
		require.False(t, a.told(2, "b"), "the node cannot check cells before the import")

		a.run(func() { a.imported[testRoot] = block })
		a.addBlock(testRoot, testSlot)
		wait(requestDelay - 1)
		require.False(t, a.told(2, "b"), "the execution client can still have the blobs")
		wait(1)
		require.True(t, a.told(2, "b"))
	})
}

// The node publishes its own block with a custody of column 1. The import raises it to columns 1 to 3.
func TestExchangeAddsColumnsAtImportOfOwnBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a, b := n.add("a", 1, 2, 3), n.add("b", 1, 2)
		n.connect(a, b)
		b.importBlock(testRoot)
		b.offer(testColumn(2))
		a.published = map[common.Hash]blockInfo{testRoot: testBlock(testRoot, testSlot, testBlobs, 1)}
		block := a.imported[testRoot]
		delete(a.imported, testRoot)
		a.offer(testColumn(1))
		a.requestColumns(testRoot, testSlot)
		synctest.Wait()
		require.Equal(t, []uint64{1}, a.knownBlock(testRoot).needed)
		require.Equal(t, []string{"a>b 1:[0 1 2]"}, n.sentCells())

		a.run(func() { a.imported[testRoot] = block })
		a.offer(testColumn(3)) // the import event is not handled yet
		a.addBlock(testRoot, testSlot)
		synctest.Wait()
		require.Equal(t, []uint64{1, 2, 3}, a.knownBlock(testRoot).needed)
		require.Equal(t, []uint64{2}, a.completed, "the earlier end of the wait still counts")
		require.Equal(t, []string{"a>b 1:[0 1 2]", "b>a 2:[0 1 2]"}, n.sentCells())
		require.True(t, a.assembler.isComplete(testRoot, 1))
		require.True(t, a.assembler.isComplete(testRoot, 3))
		require.Empty(t, a.pending)
	})
}

func TestExchangeLimitsPendingBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1)
		root := func(i int) common.Hash { return common.Hash{9, byte(i)} }
		a.requestColumns(root(0), testSlot)
		a.requestColumns(root(1), testSlot-1)
		for i := range maxPendingBlocks - 1 {
			a.requestColumns(root(i+2), testSlot)
		}
		synctest.Wait()
		require.Len(t, a.pending, maxPendingBlocks)
		require.NotContains(t, a.pending, root(1), "the oldest one")
		a.requestColumns(root(1), testSlot-1)
		synctest.Wait()
		require.NotContains(t, a.pending, root(1))

		n.slot.Add(2)
		wait(refreshInterval)
		require.Empty(t, a.pending)
	})
}

func TestInspectRPCCutsLongGroupID(t *testing.T) {
	require.NoError(t, inspectRPC("a", &pubsub.RPC{}))
	for _, length := range []int{0, groupIDLength, groupIDLength + 1, 1 << 20} {
		id := make([]byte, length)
		copy(id, testGroupID)
		rpc := &pubsub.RPC{RPC: pb.RPC{Partial: &pb.PartialMessagesExtension{GroupID: id}}}
		require.NoError(t, inspectRPC("a", rpc))
		require.Equal(t, id[:min(length, groupIDLength+1)], rpc.Partial.GroupID)
		if length > groupIDLength {
			require.NotSame(t, &id[0], &rpc.Partial.GroupID[0], "the long array can be freed")
		}
	}
	_, err := decodeGroupID(append(slices.Clone(testGroupID), 0))
	require.Error(t, err)
}

func TestExchangeLimitsQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t.Context(), &clparams.MainnetBeaconConfig, func() uint64 { return testSlot })
		// fill returns how many messages of the peer fit.
		fill := func(from string, size int) (n int) {
			for x.enqueue(cellMessage{from: peer.ID(from), groupID: &cltypes.PartialDataColumnGroupID{}, sidecar: make([]byte, size)}) {
				n++
			}
			return n
		}
		x.maxMessageSize = maxQueuedBytesPerPeer / 2 // as with more blobs
		require.Equal(t, 2, fill("a", x.maxMessageSize))
		require.Zero(t, fill("a", 1), "limit of the bytes of one peer")
		require.Equal(t, maxQueuedMessagesPerPeer, fill("b", 1))
		require.Equal(t, 2, fill("c", x.maxMessageSize))
		require.Equal(t, 2, fill("d", x.maxMessageSize))
		require.Equal(t, 1, fill("e", x.maxMessageSize), "limit of the bytes")

		queued := 2 + maxQueuedMessagesPerPeer + 5
		for from := 'f'; queued < maxQueuedMessages; from++ {
			n := fill(string(from), 0)
			require.NotZero(t, n)
			queued += n
		}
		require.Equal(t, maxQueuedMessages, queued)
		require.Zero(t, fill("z", 0), "limit of the messages")

		x.node.block = func(common.Hash) (blockInfo, bool, error) { return blockInfo{}, false, errUnknownBlock }
		go x.runReceiver()
		synctest.Wait()
		require.Zero(t, x.queuedBytes)
		require.Empty(t, x.queuedByPeer)
		require.Empty(t, x.received)

		addFeedback := func(from string) int {
			before := len(x.feedback)
			for range maxQueuedFeedback {
				x.addFeedback("", peer.ID(from), pubsub.PeerFeedbackInvalidMessage)
			}
			return len(x.feedback) - before
		}
		require.Equal(t, maxQueuedFeedbackPerPeer, addFeedback("a"), "limit of one peer")
		for from := 'b'; len(x.feedback) < maxQueuedFeedback; from++ {
			require.NotZero(t, addFeedback(string(from)))
		}
		require.Zero(t, addFeedback("z"), "limit of all peers")
		x.takeWork()
		require.Equal(t, maxQueuedFeedbackPerPeer, addFeedback("a"))
	})
}

func TestExchangeStopsPublishingOldBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNetwork(t)
		a := n.add("a", 1)
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		n.slot.Add(1)
		a.openStream("b")
		wait(refreshInterval)
		require.Equal(t, 1, a.metadata, "peers still request columns of the previous slot")
		n.slot.Add(1)
		a.openStream("c")
		a.run(func() { a.ext.EmitGossip(testTopic(1), []peer.ID{"d"}) })
		wait(refreshInterval)
		require.Equal(t, 1, a.metadata)

		old := common.Hash{2}
		a.imported[old] = testBlock(old, testSlot, testBlobs, 1)
		a.importBlock(old)
		a.addBlock(old, testSlot+2) // the slot of the event is wrong
		column := testColumn(1)
		column.BeaconBlockRoot = old
		a.offer(column)
		require.NotContains(t, a.blocks, old)
		require.Empty(t, a.pending)
	})
}

func TestExchangeRefreshesRecentBlocks(t *testing.T) {
	slot := uint64(testSlot)
	x := newExchange(t.Context(), &clparams.MainnetBeaconConfig, func() uint64 { return slot })
	x.assembler = newAssembler(x.ctx, nil, nil, nil)
	require.True(t, x.startAssembly(testBlock(testRoot, testSlot, testBlobs, 1, 2)))
	for _, want := range []int{2, 2, 0} {
		x.takeWork()
		x.refresh()
		require.Len(t, x.dirty, want, "slot %d", slot)
		slot++
	}
}

func TestExchangeIgnoresMetadataOfOtherSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		a.importBlock(testRoot)
		receive := func(groupID []byte) peerStates {
			peers := make(peerStates)
			metadata := encodeTestMetadata(t, bits(testBlobs), bits(testBlobs))
			require.NoError(t, a.onIncomingRPC("b", peers, &pb.PartialMessagesExtension{
				TopicID: new(testTopic(1)), GroupID: groupID, PartsMetadata: metadata,
			}))
			return peers
		}
		require.NotEmpty(t, receive(testGroupID))
		require.Empty(t, receive(groupIDOf(testRoot, testSlot+1)))
		require.NotEmpty(t, receive(groupIDOf(common.Hash{9}, testSlot)), "the block can be imported later")
	})
}

func TestExchangeGivesFeedbackForDroppedBlock(t *testing.T) {
	for want, cell := range map[string]das.PartialCell{"b 1 invalid": badCell(1, 0), "b 1 useful": testCell(1, 0)} {
		t.Run(want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testFeedbackForDroppedBlock(t, cell, want)
			})
		})
	}
}

func testFeedbackForDroppedBlock(t *testing.T, cell das.PartialCell, want string) {
	n := newTestNetwork(t)
	a := n.add("a", 1)
	verify, hold := a.assembler.verify, make(chan struct{})
	a.assembler.verify = func(cells []das.PartialCell, commitments *solid.ListSSZ[*cltypes.KZGCommitment]) error {
		<-hold
		return verify(cells, commitments)
	}
	a.importBlock(testRoot)
	require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, encodeTestCells(t, cell)))
	n.slot.Add(2)
	wait(2 * refreshInterval)
	a.addNewerBlocks()
	require.NotContains(t, a.blocks, testRoot)
	require.Empty(t, a.feedback)
	close(hold)
	synctest.Wait()
	require.Equal(t, []string{want}, a.feedback)
}

func TestExchangeTracksBlocksOfAssembler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1, 2)
		roots := []common.Hash{testRoot}
		for i := range byte(maxBlocks) {
			roots = append(roots, common.Hash{i + 2})
			a.imported[roots[i+1]] = testBlock(roots[i+1], testSlot, testBlobs, 1, 2)
		}
		// Blocks are dropped and added again while the publisher handles their columns.
		for range 50 {
			var adding sync.WaitGroup
			for i := range roots {
				adding.Go(func() {
					for j := range 20 {
						a.addBlock(roots[(i+j)%len(roots)], testSlot)
					}
				})
			}
			adding.Wait()
			synctest.Wait()
			require.Len(t, a.blocks, maxBlocks)
			require.ElementsMatch(t, slices.Collect(maps.Keys(a.assembler.blocks)), slices.Collect(maps.Keys(a.blocks)))
		}
	})
}

func TestExchangeWithoutBlobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newTestNetwork(t).add("a", 1)
		a.imported[testRoot] = testBlock(testRoot, testSlot, 0, 1)
		a.importBlock(testRoot)
		a.offer(testColumn(1))
		require.Empty(t, a.blocks)
		require.NoError(t, a.receiveFrom("b", testTopic(1), testGroupID, nil, encodeTestCells(t, testCell(1, 0))))
		require.Equal(t, []string{"b 1 invalid"}, a.feedback)
	})
}

func TestPeerStateUpdate(t *testing.T) {
	now := time.Now()
	p := &peerState{}
	p.update(bits(3, 0), bits(3, 1, 2), now)
	p.update(bits(3, 1), bits(3, 2), now)
	require.Equal(t, bits(3, 1), p.available)
	require.Equal(t, bits(3, 2), p.requests)
}

func messageWrittenAt(now time.Time) *outboundMessage {
	m := &outboundMessage{}
	m.written.Store(&now)
	return m
}

func TestPeerStateResends(t *testing.T) {
	column := &columnSnapshot{cells: testColumnCells(0, 1, 2)}
	have, all := column.have(), bits(3, 0, 1, 2)
	now := time.Now()
	p := &peerState{}
	require.Zero(t, p.wantedCells(column).Count())
	p.update(bits(3), bits(3, 0), now)
	require.Equal(t, bits(3, 0), p.wantedCells(column))
	p.delivered(have, bits(3, 0), messageWrittenAt(now), now)
	require.Zero(t, p.wantedCells(column).Count())

	now = now.Add(resendAfter - 1)
	p.update(bits(3), all, now)
	require.Equal(t, bits(3, 1, 2), p.wantedCells(column))
	p.delivered(have, bits(3, 1, 2), messageWrittenAt(now), now)
	require.Zero(t, p.wantedCells(column).Count())

	now = now.Add(1)
	p.update(bits(3), bits(3, 1, 2), now)
	require.Zero(t, p.wantedCells(column).Count(), "the peer does not request the old cell any more")
	p.update(bits(3, 1), all, now)
	require.Equal(t, bits(3, 0), p.wantedCells(column), "the other cells were sent just now")
	for range maxResends {
		require.Equal(t, bits(3, 0), p.wantedCells(column))
		p.delivered(have, bits(3, 0), messageWrittenAt(now), now)
		require.Zero(t, p.wantedCells(column).Count(), "only after the peer requests it again")
		p.update(all, all, now)
		p.update(bits(3, 1, 2), all, now)
		require.Zero(t, p.wantedCells(column).Count(), "a peer that lost the cell has to wait too")
		now = now.Add(resendAfter)
		p.update(bits(3, 1, 2), all, now)
	}
	require.Zero(t, p.wantedCells(column).Count())
}

func testColumnCells(blobs ...int) []*cltypes.Cell {
	cells := make([]*cltypes.Cell, testBlobs)
	for _, blob := range blobs {
		cells[blob] = testCell(1, blob).Cell
	}
	return cells
}

func TestPeerStateIgnoresWrongLength(t *testing.T) {
	column := &columnSnapshot{cells: testColumnCells(0, 1, 2)}
	now := time.Now()
	p := &peerState{}
	p.update(bits(3), bits(3, 0), now)
	p.delivered(column.have(), bits(3, 0), messageWrittenAt(now), now)
	p.update(bits(4, 0, 1), bits(4, 0, 1, 2, 3), now)
	require.Zero(t, p.wantedCells(column).Count())
	require.False(t, p.offers(bits(3)))
	p.update(bits(3), bits(3, 0), now)
	require.Zero(t, p.wantedCells(column).Count(), "cell 0 was sent just now")
}

func TestGroupID(t *testing.T) {
	id := groupIDOf(testRoot, 0x0102)
	require.Equal(t, slices.Concat([]byte{1}, testRoot[:], []byte{2, 1, 0, 0, 0, 0, 0, 0}), id)
	decoded, err := decodeGroupID(id)
	require.NoError(t, err)
	require.Equal(t, testRoot, decoded.BeaconBlockRoot)
	require.Equal(t, uint64(0x0102), decoded.Slot)
	encoded, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, id[1:], encoded)
}

func TestColumnOfTopic(t *testing.T) {
	for topic, want := range map[string]uint64{testTopic(0): 0, testTopic(127): 127} {
		column, ok := columnOfTopic(topic)
		require.True(t, ok)
		require.Equal(t, want, column)
	}
	for _, topic := range []string{"", "data_column_sidecar_1", "/eth2/01020304/beacon_block/ssz_snappy", "/eth2/01020304/data_column_sidecar_x/ssz_snappy"} {
		_, ok := columnOfTopic(topic)
		require.False(t, ok, topic)
	}
}

func TestEncodedSizes(t *testing.T) {
	for _, blobs := range []int{1, 7, 8, 21} {
		column := &columnSnapshot{version: clparams.GloasVersion}
		for blob := range blobs {
			cell := testCell(1, blob)
			column.cells, column.proofs = append(column.cells, cell.Cell), append(column.proofs, cell.Proof)
		}
		encoded, err := column.encodeCells(column.have())
		require.NoError(t, err)
		require.Len(t, encoded, sidecarSize(blobs, blobs))
		encoded, err = column.encodeCells(bits(uint64(blobs), 0))
		require.NoError(t, err)
		require.Len(t, encoded, sidecarSize(blobs, 1))

		metadata, err := encodeMetadata(clparams.GloasVersion, column.have())
		require.NoError(t, err)
		require.Len(t, metadata, maxMetadataSize(blobs))
		available, requests, err := decodeMetadata(metadata, uint64(blobs))
		require.NoError(t, err)
		require.Equal(t, column.have(), available)
		require.EqualValues(t, blobs, requests.Count(), "Lighthouse expects that a request is never withdrawn")
		_, _, err = decodeMetadata(append(metadata, 0), uint64(blobs))
		require.ErrorContains(t, err, "at most")
	}
}
