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

package forkchoice

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	gossipmock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/p2p/enode"
)

const (
	gloasSlot          = 12 * time.Second
	gloasPayloadDue    = 6 * time.Second
	gloasVoteDue       = 9 * time.Second
	gloasCustodyGrace  = 1500 * time.Millisecond
	columnRequestSlack = 600 * time.Millisecond
)

type columnRequest struct {
	at      time.Duration
	columns map[common.Hash][]uint64
}

type emptyColumnSentinel struct {
	sentinelproto.SentinelClient
	metadata  []byte
	slotStart time.Time

	mu       sync.Mutex
	requests []columnRequest
}

func (s *emptyColumnSentinel) GetPeers(context.Context, *sentinelproto.EmptyMessage, ...grpc.CallOption) (*sentinelproto.PeerCount, error) {
	return &sentinelproto.PeerCount{Active: 1}, nil
}

func (s *emptyColumnSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{Peers: []*sentinelproto.Peer{{Pid: "peer"}}}, nil
}

func (s *emptyColumnSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	peer := &sentinelproto.Peer{Pid: "peer"}
	if strings.Contains(req.Topic, "metadata") {
		return &sentinelproto.ResponseData{Data: s.metadata, Peer: peer}, nil
	}
	ids := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](128)
	if err := ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(req.Data), ids, clparams.FuluVersion); err != nil {
		return nil, err
	}
	columns := map[common.Hash][]uint64{}
	ids.Range(func(_ int, id *cltypes.DataColumnsByRootIdentifier, _ int) bool {
		id.Columns.Range(func(_ int, column uint64, _ int) bool {
			columns[id.BlockRoot] = append(columns[id.BlockRoot], column)
			return true
		})
		return true
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, columnRequest{at: time.Since(s.slotStart), columns: columns})
	return &sentinelproto.ResponseData{Peer: peer}, nil
}

type gloasColumnNode struct {
	store     *ForkChoiceStore
	block     *cltypes.SignedBeaconBlock
	root      common.Hash
	columns   blob_storage.DataColumnStorage
	custody   []uint64
	sentinel  *emptyColumnSentinel
	slotStart time.Time
}

func playGloasSlot(t *testing.T, syncing bool, play func(t *testing.T, n *gloasColumnNode)) {
	t.Helper()
	kzg.InitKZGCtx()
	if clparams.GetBeaconConfig() == nil {
		cfg := gloasTestConfig()
		clparams.InitGlobalStaticConfig(&cfg)
	}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeDB, err := enode.OpenDBEx(t.Context(), "", t.TempDir(), log.Root())
	require.NoError(t, err)
	t.Cleanup(nodeDB.Close)
	localNode := enode.NewLocalNode(nodeDB, key)

	synctest.Test(t, func(t *testing.T) {
		store, _, block := prepareEmbeddedPtcVoteBlock(t, 0, nil, nil, false, nil)
		cfg := store.beaconCfg
		block.Block.Body.GetSignedExecutionPayloadBid().Message.BlobKzgCommitments.Append(new(cltypes.KZGCommitment))
		n := &gloasColumnNode{store: store, block: block, root: mustRoot(t, block), slotStart: time.Now()}
		store.ethClock = eth_clock.NewEthereumClock(uint64(n.slotStart.Unix())-block.Block.Slot*cfg.SecondsPerSlot, common.Hash{}, cfg)
		if !syncing {
			head := state.New(cfg)
			head.SetVersion(clparams.GloasVersion)
			require.NoError(t, head.SetSlot(block.Block.Slot-1))
			require.NoError(t, store.syncedDataManager.OnHeadState(head))
		}
		require.Equal(t, syncing, store.syncedDataManager.Syncing())

		var metadata bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&metadata, &cltypes.Metadata{Syncnets: new([1]byte), CustodyGroupCount: &cfg.NumberOfColumns}))
		n.sentinel = &emptyColumnSentinel{metadata: metadata.Bytes(), slotStart: n.slotStart}
		n.columns = blob_storage.NewDataColumnStore(afero.NewMemMapFs(), cfg, beaconevents.NewEventEmitter())
		networkConfig := clparams.NetworkConfigs[chainspec.MainnetChainID]
		custody := peerdasstate.NewPeerDasState(cfg, &networkConfig)
		custody.SetLocalNodeID(localNode)
		mine, err := custody.GetMyCustodyColumns()
		require.NoError(t, err)
		n.custody = slices.Sorted(maps.Keys(mine))
		gossip := gossipmock.NewMockGossip(gomock.NewController(t))
		gossip.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		peerDas := das.NewPeerDas(rpc.NewBeaconRpcP2P(t.Context(), n.sentinel, cfg, store.ethClock), cfg, &clparams.CaplinConfig{}, n.columns, nil, nil,
			localNode.ID(), store.ethClock, custody, gossip, nil, mdbxtest.NewTestDB(t, dbcfg.ChainDB))
		peerDas.SetForkChoice(store)
		store.InitPeerDas(peerDas)
		peerDas.Start(t.Context())

		play(t, n)
	})
}

func (n *gloasColumnNode) sleepUntil(at time.Duration) {
	time.Sleep(time.Until(n.slotStart.Add(at)))
	synctest.Wait()
}

func (n *gloasColumnNode) importBlock(t *testing.T, at time.Duration) {
	t.Helper()
	n.sleepUntil(at)
	require.NoError(t, n.store.OnBlock(t.Context(), n.block, false, false, false))
}

func (n *gloasColumnNode) receiveEnvelope(t *testing.T, at time.Duration) {
	t.Helper()
	n.sleepUntil(at)
	n.store.mu.Lock()
	defer n.store.mu.Unlock()
	require.ErrorIs(t, n.store.checkDataAvailability(n.block, n.root), ErrEIP7594ColumnDataNotAvailable)
}

func (n *gloasColumnNode) receiveColumns(t *testing.T, columns []uint64) {
	t.Helper()
	for _, column := range columns {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		sidecar.Slot, sidecar.Index, sidecar.BeaconBlockRoot = n.block.Block.Slot, column, n.root
		require.NoError(t, n.columns.WriteColumnSidecars(t.Context(), n.root, int64(column), sidecar))
	}
}

func (n *gloasColumnNode) requests() []columnRequest {
	n.sentinel.mu.Lock()
	defer n.sentinel.mu.Unlock()
	return slices.Clone(n.sentinel.requests)
}

func TestGloasMissingColumnIsRequestedBeforeTheVoteWithoutAnEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arrival time.Duration
		first   time.Duration
	}{
		{name: "block on time", arrival: time.Second, first: gloasPayloadDue + gloasCustodyGrace},
		{name: "block after the payload deadline", arrival: 6800 * time.Millisecond, first: 6800*time.Millisecond + gloasCustodyGrace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			playGloasSlot(t, false, func(t *testing.T, n *gloasColumnNode) {
				n.importBlock(t, tc.arrival)
				n.receiveColumns(t, n.custody[1:])

				n.sleepUntil(gloasVoteDue)
				requests := n.requests()
				require.NotEmpty(t, requests, "no column was requested before the payload attestation deadline")
				require.GreaterOrEqual(t, requests[0].at, tc.first, "the first request")
				require.Less(t, requests[0].at, tc.first+columnRequestSlack, "the first request")
				require.Equal(t, map[common.Hash][]uint64{n.root: n.custody[:1]}, requests[0].columns)
			})
		})
	}
}

func TestGloasBlocksOfOneSlotShareTheColumnRequests(t *testing.T) {
	playGloasSlot(t, false, func(t *testing.T, n *gloasColumnNode) {
		n.importBlock(t, time.Second)
		sibling := cltypes.NewSignedBeaconBlock(n.store.beaconCfg, clparams.GloasVersion)
		sibling.Block.Slot = n.block.Block.Slot
		sibling.GetBlobKzgCommitments().Append(new(cltypes.KZGCommitment))
		siblingRoot := mustRoot(t, sibling)
		n.store.peerDas.SyncColumnDataBeforeEnvelope(sibling, siblingRoot)

		n.sleepUntil(gloasSlot)
		requests := n.requests()
		require.NotEmpty(t, requests)
		for _, request := range requests {
			require.ElementsMatch(t, []common.Hash{n.root, siblingRoot}, slices.Collect(maps.Keys(request.columns)), "the request at %s", request.at)
		}
	})
}

func TestGloasColumnsOfAWithheldPayloadAreRequestedOnlyInTheSlotOfTheBlock(t *testing.T) {
	playGloasSlot(t, false, func(t *testing.T, n *gloasColumnNode) {
		n.importBlock(t, time.Second)

		n.sleepUntil(6 * gloasSlot)
		requests := n.requests()
		require.NotEmpty(t, requests)
		require.Less(t, requests[len(requests)-1].at, gloasSlot, "the last request")
	})
}

func TestGloasColumnsThatArriveByGossipAreNotRequested(t *testing.T) {
	playGloasSlot(t, false, func(t *testing.T, n *gloasColumnNode) {
		n.importBlock(t, time.Second)
		n.sleepUntil(gloasPayloadDue + gloasCustodyGrace - 100*time.Millisecond)
		n.receiveColumns(t, n.custody)

		n.sleepUntil(3 * gloasSlot)
		require.Empty(t, n.requests())
	})
}

func TestGloasBlockRequestsNoColumnsWhileSyncing(t *testing.T) {
	playGloasSlot(t, true, func(t *testing.T, n *gloasColumnNode) {
		n.importBlock(t, time.Second)

		n.sleepUntil(3 * gloasSlot)
		require.Empty(t, n.requests())
	})
}

func TestGloasEnvelopeTakesOverTheColumnRequest(t *testing.T) {
	for _, tc := range []struct {
		name     string
		envelope time.Duration
		first    time.Duration
	}{
		{name: "envelope before the first request", envelope: 2 * time.Second, first: 2*time.Second + gloasCustodyGrace},
		{name: "envelope during the requests", envelope: 8500 * time.Millisecond, first: gloasPayloadDue + gloasCustodyGrace},
		{name: "envelope after the slot", envelope: 13 * time.Second, first: 13*time.Second + gloasCustodyGrace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			playGloasSlot(t, false, func(t *testing.T, n *gloasColumnNode) {
				n.importBlock(t, time.Second)
				n.receiveEnvelope(t, tc.envelope)

				n.sleepUntil(tc.envelope + gloasSlot)
				requests := slices.DeleteFunc(n.requests(), func(r columnRequest) bool { return r.at < tc.envelope.Truncate(gloasSlot) })
				require.NotEmpty(t, requests)
				require.GreaterOrEqual(t, requests[0].at, tc.first, "the first request")
				require.Less(t, requests[0].at, tc.first+columnRequestSlack, "the first request")
				for i := 1; i < len(requests); i++ {
					require.Less(t, requests[i].at-requests[i-1].at, 3*time.Second, "requests stopped at %s", requests[i-1].at)
				}
				require.Greater(t, requests[len(requests)-1].at, tc.envelope+gloasSlot-3*time.Second, "the last request")
			})
		})
	}
}
