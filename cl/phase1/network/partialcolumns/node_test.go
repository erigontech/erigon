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
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsub_pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	synceddatamock "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	dasmock "github.com/erigontech/erigon/cl/das/mock_services"
	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	clgossip "github.com/erigontech/erigon/cl/gossip"
	p2pmock "github.com/erigontech/erigon/cl/p2p/mock_services"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	forkchoicemock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	servicesmock "github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

// gloasBlock returns a block at testSlot that commits to the blobs.
func gloasBlock(t *testing.T, commitments *solid.ListSSZ[*cltypes.KZGCommitment]) (*cltypes.SignedBeaconBlock, common.Hash) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	block.Block.Slot = testSlot
	block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments = *commitments
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return block, root
}

type testTopics map[uint64]bool

func (topics testTopics) PartialColumnTopic(_, column uint64) (string, bool) {
	return testTopic(column), topics[column]
}

func TestNodeBlock(t *testing.T) {
	commitments := testBlock(testRoot, testSlot, 2).commitments
	block, root := gloasBlock(t, commitments)
	for name, test := range map[string]struct {
		syncing, header, stored, failed, published bool

		imported bool
		err      string
	}{
		"imported":                         {header: true, stored: true, imported: true},
		"imported, still a published job":  {header: true, stored: true, published: true, imported: true},
		"in its state transition":          {stored: true, err: errUnknownBlock.Error()},
		"published":                        {stored: true, published: true},
		"unknown":                          {err: errUnknownBlock.Error()},
		"invalid":                          {failed: true, err: "is invalid"},
		"published, but failed the import": {failed: true, published: true, err: "is invalid"},
		"syncing":                          {syncing: true, header: true, stored: true, published: true, err: errUnknownBlock.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			forkChoice := forkchoicemock.NewForkChoiceStorageMock(t)
			if test.header {
				forkChoice.Headers[root] = block.SignedBeaconBlockHeader().Header
			}
			if test.stored {
				forkChoice.Blocks[root] = block
			}
			if test.failed {
				forkChoice.InvalidBlocks = map[common.Hash]struct{}{root: {}}
			}
			blocks := servicesmock.NewMockBlockService(ctrl)
			if test.published {
				blocks.EXPECT().PublishedBlock(root).Return(block, true).AnyTimes()
			} else {
				blocks.EXPECT().PublishedBlock(root).Return(nil, false).AnyTimes()
			}
			custody := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
			custody.EXPECT().GetMyCustodyColumns().Return(map[uint64]bool{9: true, 1: true, 5: true, 3: true}, nil).AnyTimes()
			node := &Node{deps: Deps{
				Custody:    custody,
				ForkChoice: forkChoice,
				Blocks:     blocks,
				Topics:     testTopics{9: true, 1: true, 5: true, 2: true},
				Syncing:    func() bool { return test.syncing },
			}}
			info, imported, err := node.block(root)
			require.Equal(t, test.imported, imported)
			if test.err != "" {
				require.ErrorContains(t, err, test.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, blockInfo{
				root: root, slot: testSlot, version: clparams.GloasVersion, commitments: block.GetBlobKzgCommitments(),
				needed: []uint64{1, 5, 9}, // in custody, and the topic uses partial messages
			}, info)
		})
	}
}

// caplinNode is what Caplin runs for data columns: the gossip manager, the column service, its storage and maybe a Node.
type caplinNode struct {
	*Node      // nil without partial messages
	t          *testing.T
	host       host.Host
	forkChoice *forkchoicemock.ForkChoiceStorageMock
	events     *beaconevents.EventEmitter
	columns    services.DataColumnSidecarService
	storage    blob_storage.DataColumnStorage
	gossip     *gossip.GossipManager

	mu        sync.Mutex
	custody   map[uint64]bool
	published *cltypes.SignedBeaconBlock // waits for its import
	full      int                        // full columns from peers
	useful    []peer.ID
}

// countingTracer counts the full messages in the RPCs of peers.
type countingTracer struct {
	sendTracer
	node *caplinNode
}

func (t countingTracer) RecvRPC(rpc *pubsub.RPC) {
	t.node.mu.Lock()
	defer t.node.mu.Unlock()
	t.node.full += len(rpc.Publish)
}
func (countingTracer) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (countingTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}
func (countingTracer) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (countingTracer) OnClosedOutboundStream(peer.ID)                       {}

func newCaplinNode(t *testing.T, network mocknet.Mocknet, clock eth_clock.EthereumClock, beacon *clparams.BeaconChainConfig, partial bool) *caplinNode {
	h, err := network.GenPeer()
	require.NoError(t, err)
	n := &caplinNode{t: t, host: h, forkChoice: forkchoicemock.NewForkChoiceStorageMock(t), events: beaconevents.NewEventEmitter(), custody: map[uint64]bool{1: true}}
	options := []pubsub.Option{
		pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithNoAuthor(),
		pubsub.WithMessageIdFn(func(m *pubsub_pb.Message) string { return string(m.Data) }),
		pubsub.WithRawTracer(countingTracer{node: n}),
		pubsub.WithPeerScore(&pubsub.PeerScoreParams{
			Topics:           make(map[string]*pubsub.TopicScoreParams),
			AppSpecificScore: func(peer.ID) float64 { return 0 },
			DecayInterval:    time.Second,
			DecayToZero:      0.01,
		}, &pubsub.PeerScoreThresholds{}),
	}
	if partial {
		n.Node = NewNode(t.Context(), beacon, clock.GetCurrentSlot)
		options = append(options, n.PubsubOptions()...)
	}
	ps, err := pubsub.NewGossipSub(t.Context(), h, options...)
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	manager := p2pmock.NewMockP2PManager(ctrl)
	manager.EXPECT().Pubsub().Return(ps).AnyTimes()
	manager.EXPECT().Host().Return(h).AnyTimes()
	manager.EXPECT().BandwidthCounter().Return(metrics.NewBandwidthCounter()).AnyTimes()
	manager.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	synced := synceddatamock.NewMockSyncedData(ctrl)
	synced.EXPECT().Syncing().Return(false).AnyTimes()
	custody := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
	custody.EXPECT().GetMyCustodyColumns().DoAndReturn(func() (map[uint64]bool, error) {
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.custody, nil
	}).AnyTimes()
	peerDas := dasmock.NewMockPeerDas(ctrl)
	peerDas.EXPECT().TryScheduleRecover(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	peerDas.EXPECT().StateReader().Return(custody).AnyTimes()
	n.forkChoice.MockPeerDas = peerDas
	blocks := servicesmock.NewMockBlockService(ctrl)
	blocks.EXPECT().PublishedBlock(gomock.Any()).DoAndReturn(func(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.published, n.published != nil
	}).AnyTimes()

	networkConfig := clparams.NetworkConfigs[1]
	n.gossip = gossip.NewGossipManager(t.Context(), manager, beacon, &networkConfig, clock, false, 0, datasize.GB, datasize.GB, false)
	n.storage = blob_storage.NewDataColumnStore(afero.NewMemMapFs(), beacon, n.events)
	n.columns = services.NewDataColumnSidecarService(t.Context(), beacon, clock, n.forkChoice, synced, n.storage, n.events, n.gossip)
	if partial {
		n.Start(ps, n.events, Deps{
			Custody:    custody,
			ForkChoice: n.forkChoice,
			Blocks:     blocks,
			Columns:    n.columns,
			Topics:     n.gossip,
			Syncing:    synced.Syncing,
			PeerUseful: func(id peer.ID) {
				n.mu.Lock()
				defer n.mu.Unlock()
				n.useful = append(n.useful, id)
			},
		})
		n.gossip.SetPartialColumns(n)
	}
	gossip.RegisterGossipService(n.gossip, n.columns, gossip.WithBeginVersion(clparams.FuluVersion))
	n.subscribe(1)
	return n
}

func (n *caplinNode) subscribe(column uint64) {
	require.NoError(n.t, n.gossip.SubscribeWithExpiry(clgossip.TopicNameDataColumnSidecar(column), time.Now().Add(time.Hour)))
}

// raiseCustody does what the import of a block does when new validators connect.
func (n *caplinNode) raiseCustody(columns ...uint64) {
	custody := make(map[uint64]bool)
	for _, column := range columns {
		custody[column] = true
	}
	n.mu.Lock()
	n.custody = custody
	n.mu.Unlock()
	for _, column := range columns {
		n.subscribe(column)
	}
}

func (n *caplinNode) importBlock(block *cltypes.SignedBeaconBlock, root common.Hash) {
	n.forkChoice.Blocks[root] = block
	n.forkChoice.Headers[root] = block.SignedBeaconBlockHeader().Header
	n.events.State().SendBlock(&beaconevents.BlockData{Slot: block.Block.Slot, Block: root})
}

func (n *caplinNode) stored(root common.Hash) []uint64 {
	columns, err := n.storage.GetSavedColumnIndex(n.t.Context(), testSlot, root)
	require.NoError(n.t, err)
	slices.Sort(columns)
	return columns
}

func TestNodesExchangeColumns(t *testing.T) {
	cells, commitments := realCells(t, 2, 3)
	block, root := gloasBlock(t, commitments)
	var columns []*cltypes.DataColumnSidecar // 1 and 2
	for index := uint64(1); index < 3; index++ {
		column := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		column.Index, column.Slot, column.BeaconBlockRoot = index, testSlot, root
		for _, cell := range cells {
			if cell.Column == index {
				column.Column.Append(cell.Cell)
				column.KzgProofs.Append(cell.Proof)
			}
		}
		columns = append(columns, column)
	}
	beacon := clparams.MainnetBeaconConfig
	beacon.AltairForkEpoch, beacon.BellatrixForkEpoch, beacon.CapellaForkEpoch, beacon.DenebForkEpoch = 0, 0, 0, 0
	beacon.ElectraForkEpoch, beacon.FuluForkEpoch, beacon.GloasForkEpoch = 0, 0, 0
	beacon.InitializeForkSchedule()

	exchange := func(t *testing.T, sourceImported bool) {
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-testSlot*beacon.SecondsPerSlot, common.Hash{}, &beacon)
		network := mocknet.New()
		defer func() { require.NoError(t, network.Close()) }()
		connect := func(a, b *caplinNode) {
			_, err := network.LinkPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
			_, err = network.ConnectPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
		}
		source, partial := newCaplinNode(t, network, clock, &beacon, true), newCaplinNode(t, network, clock, &beacon, true)
		plain := newCaplinNode(t, network, clock, &beacon, false)
		connect(source, partial)
		connect(partial, plain)
		wait(3 * time.Second)
		for _, n := range []*caplinNode{source, partial, plain} {
			n.raiseCustody(1, 2)
		}
		wait(time.Second)
		require.Equal(t, uint64(testSlot), clock.GetCurrentSlot())

		if sourceImported {
			source.importBlock(block, root)
		} else {
			source.mu.Lock()
			source.published = block
			source.mu.Unlock()
		}
		partial.importBlock(block, root)
		plain.importBlock(block, root)
		source.columns.PublishColumns(t.Context(), columns) // built from its own blobs
		wait(requestDelay / 2)
		require.Empty(t, partial.stored(root), "it waits for its execution client")
		partial.RequestColumns(root, testSlot)
		wait(requestDelay / 4)
		require.Equal(t, []uint64{1, 2}, partial.stored(root))
		require.Equal(t, []uint64{1, 2}, plain.stored(root))
		require.Zero(t, partial.full)
		require.Zero(t, source.full)
		require.Equal(t, 2, plain.full)
		require.Equal(t, []peer.ID{source.host.ID(), source.host.ID()}, partial.useful)
	}
	t.Run("imported block", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { exchange(t, true) })
	})
	t.Run("own block before its import", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { exchange(t, false) })
	})
}
