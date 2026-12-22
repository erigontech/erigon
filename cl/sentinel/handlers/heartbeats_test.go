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

package handlers

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/cl/p2p"
	forkchoicemock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/handshake"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

var (
	attnetsTestVal  = [8]byte{1, 5, 6}
	syncnetsTestVal = [1]byte{56}
)

type rawSSZ []byte

func (r rawSSZ) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, r...), nil
}

func (r rawSSZ) EncodingSizeSSZ() int {
	return len(r)
}

func newkey() *ecdsa.PrivateKey {
	key, err := crypto.GenerateKey()
	if err != nil {
		panic("couldn't generate key: " + err.Error())
	}
	return key
}

func testLocalNode(t *testing.T) *enode.LocalNode {
	db, err := enode.OpenDBEx(context.TODO(), "", "", log.Root())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ln := enode.NewLocalNode(db, newkey())
	ln.Set(enr.WithEntry("attnets", attnetsTestVal))
	ln.Set(enr.WithEntry("syncnets", syncnetsTestVal))
	return ln
}

func newHeartbeatTestStream(t *testing.T, protocolID protocol.ID) (network.Stream, host.Host) {
	t.Helper()
	ctx := t.Context()

	localHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { localHost.Close() })

	remoteHost, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { remoteHost.Close() })

	err = localHost.Connect(ctx, peer.AddrInfo{
		ID:    remoteHost.ID(),
		Addrs: remoteHost.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)
	f := forkchoicemock.NewForkChoiceStorageMock(t)
	ethClock := getEthClock(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		localHost,
		&clparams.NetworkConfig{},
		testLocalNode(t),
		beaconCfg,
		ethClock,
		nil, f, nil, nil, nil, true, nil,
	)
	c.Start()

	stream, err := remoteHost.NewStream(ctx, localHost.ID(), protocolID)
	require.NoError(t, err)
	return stream, localHost
}

func requireResponseCode(t *testing.T, stream network.Stream, expected byte) {
	t.Helper()
	responseCode := make([]byte, 1)
	_, err := stream.Read(responseCode)
	require.NoError(t, err)
	require.Equal(t, expected, responseCode[0])
}

func TestPing(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.PingProtocolV1))

	err := ssz_snappy.EncodeAndWrite(stream, &cltypes.Ping{Id: 1})
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(SuccessfulResponsePrefix))

	p := &cltypes.Ping{}

	err = ssz_snappy.DecodeAndReadNoForkDigest(stream, p, clparams.Phase0Version)
	require.NoError(t, err)
}

func TestPingRejectsEmptyRequest(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.PingProtocolV1))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestPingRejectsTruncatedRequest(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.PingProtocolV1))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, 7))))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestPingRejectsOversizedRequest(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.PingProtocolV1))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, 9))))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestPingRejectsTrailingBytes(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.PingProtocolV1))
	var request bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&request, &cltypes.Ping{Id: 1}))
	require.NoError(t, request.WriteByte(0))
	_, err := stream.Write(request.Bytes())
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestGoodbye(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.GoodbyeProtocolV1))
	sendGoodbye(t, stream, 0)
}

func TestGoodbyeLogsAgentVersionForHighReason(t *testing.T) {
	stream, localHost := newHeartbeatTestStream(t, protocol.ID(communication.GoodbyeProtocolV1))
	const agentVersion = "remote-client/v1.2.3"
	require.NoError(t, localHost.Peerstore().Put(stream.Conn().LocalPeer(), "AgentVersion", agentVersion))

	records := make(chan *log.Record, 16)
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.ChannelHandler(records))
	t.Cleanup(func() { log.Root().SetHandler(previous) })

	sendGoodbye(t, stream, 251)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case record := <-records:
			if record.Msg != "Received goodbye message from peer" {
				continue
			}
			require.Equal(t, log.LvlWarn, record.Lvl)
			require.Equal(t, []any{"v", agentVersion}, record.Ctx)
			return
		case <-deadline:
			t.Fatal("goodbye warning was not logged")
		}
	}
}

func sendGoodbye(t *testing.T, stream network.Stream, reason uint64) {
	t.Helper()
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, &cltypes.Ping{Id: reason}))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(SuccessfulResponsePrefix))

	p := &cltypes.Ping{}

	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(stream, p, clparams.Phase0Version))
}

func TestGoodbyeRejectsOversizedRequest(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.GoodbyeProtocolV1))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, 9))))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestGoodbyeRejectsTrailingBytes(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.GoodbyeProtocolV1))
	var request bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&request, &cltypes.Ping{Id: 1}))
	require.NoError(t, request.WriteByte(0))
	_, err := stream.Write(request.Bytes())
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestGoodbyeRejectsMaxDeclaredLength(t *testing.T) {
	stream, _ := newHeartbeatTestStream(t, protocol.ID(communication.GoodbyeProtocolV1))
	var header [binary.MaxVarintLen64]byte
	headerLen := binary.PutUvarint(header[:], 16*1024*1024)

	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
	_, err := stream.Write(header[:headerLen])
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())
	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestMetadataSnapshotAtPQ(t *testing.T) {
	for _, topic := range []string{communication.MetadataProtocolV2, communication.MetadataProtocolV3} {
		t.Run(topic, func(t *testing.T) {
			netCfg, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
			node := testLocalNode(t)
			node.Set(enr.WithEntry(netCfg.CgcKey, uint64(8)))
			before := node.Node()
			ctrl := gomock.NewController(t)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 {
				node.Delete(enr.WithEntry(netCfg.SyncCommsSubnetKey, nil))
				return cfg.FuluForkEpoch
			})
			das := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
			das.EXPECT().GetAdvertisedCgc().Return(uint64(8)).AnyTimes()
			c := &ConsensusHandlers{me: node, netCfg: netCfg, beaconConfig: cfg, ethClock: clock, peerdasStateReader: das}
			stream := &envelopeHandlerStream{protocol: protocol.ID(topic)}
			require.NoError(t, c.metadataHandler(stream))
			require.Equal(t, []byte{SuccessfulResponsePrefix}, stream.response.Next(1))
			size := uint64(17)
			if topic == communication.MetadataProtocolV3 {
				size = 25
			}
			var got cltypes.Metadata
			require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigestExact(&stream.response, &got, clparams.FuluVersion, size))
			require.Equal(t, before.Seq(), got.SeqNumber)
			require.Equal(t, &syncnetsTestVal, got.Syncnets)
		})
	}
}

func TestMetadataCustodySnapshot(t *testing.T) {
	netCfg, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = cfg.FuluForkEpoch, cfg.FuluForkEpoch, cfg.FuluForkEpoch
	node := testLocalNode(t)
	node.Set(enr.WithEntry(netCfg.CgcKey, uint64(8)))
	before := node.Node()
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().Return(cfg.PQForkEpoch)
	das := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
	das.EXPECT().GetAdvertisedCgc().DoAndReturn(func() uint64 {
		node.Set(enr.WithEntry(netCfg.CgcKey, uint64(9)))
		return 9
	}).AnyTimes()
	c := &ConsensusHandlers{me: node, netCfg: netCfg, beaconConfig: cfg, ethClock: clock, peerdasStateReader: das}
	stream := &envelopeHandlerStream{protocol: protocol.ID(communication.MetadataProtocolV4)}
	require.NoError(t, c.metadataHandler(stream))
	require.Equal(t, []byte{SuccessfulResponsePrefix}, stream.response.Next(1))
	var got cltypes.Metadata
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigestExact(&stream.response, &got, clparams.PQVersion, 24))
	require.Equal(t, before.Seq(), got.SeqNumber)
	require.Equal(t, uint64(8), *got.CustodyGroupCount)
}

func TestMetadataProtocols(t *testing.T) {
	ctx := t.Context()
	server, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { server.Close() })
	client, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.NoError(t, client.Connect(ctx, peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}))

	netCfg, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = cfg.FuluForkEpoch, cfg.FuluForkEpoch, cfg.FuluForkEpoch+1
	var epoch atomic.Uint64
	epoch.Store(cfg.FuluForkEpoch - 1)
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(epoch.Load).AnyTimes()
	activated := make(chan struct{})
	clock.EXPECT().GetSlotTime(cfg.PQForkEpoch * cfg.SlotsPerEpoch).DoAndReturn(func(uint64) time.Time {
		select {
		case <-activated:
		case <-ctx.Done():
		}
		return time.Unix(0, 0)
	}).AnyTimes()
	cgc := uint64(8)
	das := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
	das.EXPECT().GetAdvertisedCgc().Return(cgc).AnyTimes()
	node := testLocalNode(t)
	node.Set(enr.WithEntry(netCfg.CgcKey, cgc))
	c := NewConsensusHandlers(ctx, nil, nil, server, netCfg, node, cfg, clock, nil, nil, nil, nil, das, false, nil)
	c.Start()
	const v4 = "/eth2/beacon_chain/req/metadata/4/ssz_snappy"
	open := func(topic string) network.Stream {
		t.Helper()
		stream, err := client.NewStream(ctx, server.ID(), protocol.ID(topic))
		require.NoError(t, err)
		require.NoError(t, stream.CloseWrite())
		return stream
	}
	check := func(topic string, size uint64, attnets [8]byte, syncnets *[1]byte, custody *uint64) {
		t.Helper()
		stream := open(topic)
		requireResponseCode(t, stream, SuccessfulResponsePrefix)
		var got cltypes.Metadata
		require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigestExact(stream, &got, cfg.GetCurrentStateVersion(epoch.Load()), size))
		require.Equal(t, cltypes.Metadata{SeqNumber: node.Node().Seq(), Attnets: attnets, Syncnets: syncnets, CustodyGroupCount: custody}, got)
	}
	early, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { early.Close() })
	require.NoError(t, early.Connect(ctx, peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}))
	stream, err := early.NewStream(ctx, server.ID(), protocol.ID(communication.MetadataProtocolV3))
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())
	_, err = stream.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	epoch.Store(cfg.PQForkEpoch - 1)
	stream, err = early.NewStream(ctx, server.ID(), v4, protocol.ID(communication.MetadataProtocolV3))
	require.NoError(t, err)
	require.Equal(t, protocol.ID(communication.MetadataProtocolV3), stream.Protocol())
	require.NoError(t, stream.CloseWrite())
	requireResponseCode(t, stream, SuccessfulResponsePrefix)
	require.NotContains(t, server.Mux().Protocols(), protocol.ID(v4))
	check(communication.MetadataProtocolV1, 16, attnetsTestVal, nil, nil)
	check(communication.MetadataProtocolV2, 17, attnetsTestVal, &syncnetsTestVal, nil)
	check(communication.MetadataProtocolV3, 25, attnetsTestVal, &syncnetsTestVal, &cgc)
	_, err = client.NewStream(ctx, server.ID(), v4)
	require.Error(t, err)

	epoch.Store(cfg.PQForkEpoch)
	close(activated)
	require.Eventually(t, func() bool {
		return slices.Contains(server.Mux().Protocols(), protocol.ID(v4))
	}, time.Second, time.Millisecond)
	attnets := [8]byte{1, 5}
	check(communication.MetadataProtocolV3, 25, attnets, &[1]byte{}, &cgc)
	node.Delete(enr.WithEntry(netCfg.SyncCommsSubnetKey, nil))
	check(v4, 24, attnets, nil, &cgc)
	check(communication.MetadataProtocolV1, 16, attnets, nil, nil)
	check(communication.MetadataProtocolV2, 17, attnets, &[1]byte{}, nil)
	require.Equal(t, c.rateLimiter.protocolLimits[communication.MetadataProtocolV3], c.rateLimiter.protocolLimits[v4])
}

func newStatusTestStream(t *testing.T, protocolID protocol.ID) (network.Stream, *cltypes.Status) {
	t.Helper()
	ethClock := getEthClock(t)
	forkDigest, err := ethClock.CurrentForkDigest()
	require.NoError(t, err)
	status := statusTestBase()
	status.ForkDigest = forkDigest
	return newStatusTestServer(t, ethClock)(protocolID), status
}

func statusTestBase() *cltypes.Status {
	return &cltypes.Status{
		FinalizedRoot:  common.Hash{1, 2, 4},
		HeadRoot:       common.Hash{1, 2, 4},
		FinalizedEpoch: 1,
		HeadSlot:       1,
	}
}

// newStatusTestServer serves status requests with the fork digest of ethClock and returns a stream opener for it.
func newStatusTestServer(t *testing.T, ethClock eth_clock.EthereumClock) func(protocol.ID) network.Stream {
	t.Helper()
	ctx := t.Context()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)
	f := forkchoicemock.NewForkChoiceStorageMock(t)
	ctrl := gomock.NewController(t)
	peerDasStateReader := peerdasstatemock.NewMockPeerDasStateReader(ctrl)
	peerDasStateReader.EXPECT().GetEarliestAvailableSlot().Return(uint64(0)).AnyTimes()
	peerDasStateReader.EXPECT().GetRealCgc().Return(uint64(0)).AnyTimes()
	peerDasStateReader.EXPECT().GetAdvertisedCgc().Return(uint64(0)).AnyTimes()

	hs := handshake.New(ctx, ethClock, &clparams.MainnetBeaconConfig, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), peerDasStateReader, p2p.NewPeerHeads(host.Network()))
	stale := statusTestBase()
	stale.ForkDigest = common.Bytes4{9, 9, 9, 9}
	hs.SetStatus(stale)
	nc := clparams.NetworkConfigs[chainspec.MainnetChainID]
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		host,
		&nc,
		testLocalNode(t),
		beaconCfg,
		ethClock,
		hs, f, nil, nil, peerDasStateReader, true, nil,
	)
	c.Start()

	return func(protocolID protocol.ID) network.Stream {
		stream, err := host1.NewStream(ctx, host.ID(), protocolID)
		require.NoError(t, err)
		return stream
	}
}

func TestStatusReplyFollowsTheForkDigestOfTheClock(t *testing.T) {
	var epoch atomic.Uint64
	digests := []common.Bytes4{{1, 1, 1, 1}, {2, 2, 2, 2}}
	ethClock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	ethClock.EXPECT().GetCurrentEpoch().DoAndReturn(epoch.Load).AnyTimes()
	ethClock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(e uint64) (common.Bytes4, error) {
		return digests[e], nil
	}).AnyTimes()
	openStream := newStatusTestServer(t, ethClock)

	for e, digest := range digests {
		epoch.Store(uint64(e))
		stream := openStream(protocol.ID(communication.StatusProtocolV1))
		require.NoError(t, ssz_snappy.EncodeAndWrite(stream, statusTestBase()))
		require.NoError(t, stream.CloseWrite())
		requireResponseCode(t, stream, byte(SuccessfulResponsePrefix))
		reply := &cltypes.Status{}
		require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(stream, reply, clparams.Phase0Version))
		require.Equal(t, [4]byte(digest), [4]byte(reply.ForkDigest))
	}
}

func TestStatus(t *testing.T) {
	stream, expectedStatus := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV1))

	// Send a Status request body (per eth2 spec the requester sends its own Status).
	reqStatus := &cltypes.Status{
		FinalizedRoot:  common.Hash{9, 8, 7},
		HeadRoot:       common.Hash{9, 8, 7},
		FinalizedEpoch: 2,
		HeadSlot:       2,
	}
	err := ssz_snappy.EncodeAndWrite(stream, reqStatus)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(SuccessfulResponsePrefix))

	p := &cltypes.Status{}

	err = ssz_snappy.DecodeAndReadNoForkDigest(stream, p, clparams.Phase0Version)
	require.NoError(t, err)

	require.Equal(t, expectedStatus, p)
}

func TestStatusRejectsEmptyRequest(t *testing.T) {
	stream, _ := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV1))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestStatusRejectsTruncatedRequest(t *testing.T) {
	stream, _ := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV1))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, 83))))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestStatusRejectsOversizedRequest(t *testing.T) {
	stream, _ := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV1))
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, 85))))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestStatusV2(t *testing.T) {
	stream, expectedStatus := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV2))
	earliestAvailableSlot := uint64(9)
	requestStatus := &cltypes.Status{
		FinalizedRoot:         common.Hash{9, 8, 7},
		HeadRoot:              common.Hash{9, 8, 7},
		FinalizedEpoch:        2,
		HeadSlot:              2,
		EarliestAvailableSlot: &earliestAvailableSlot,
	}
	require.NoError(t, ssz_snappy.EncodeAndWrite(stream, requestStatus))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(SuccessfulResponsePrefix))

	responseStatus := &cltypes.Status{}
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(stream, responseStatus, clparams.FuluVersion))
	earliestAvailableSlot = 0
	expectedStatus.EarliestAvailableSlot = &earliestAvailableSlot
	require.Equal(t, expectedStatus, responseStatus)
}

func TestStatusV2RejectsEmptyRequest(t *testing.T) {
	stream, _ := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV2))
	require.NoError(t, stream.CloseWrite())

	requireResponseCode(t, stream, byte(InvalidRequestPrefix))
}

func TestStatusV2RejectsInvalidRequestSize(t *testing.T) {
	for _, size := range []int{91, 93} {
		t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
			stream, _ := newStatusTestStream(t, protocol.ID(communication.StatusProtocolV2))
			require.NoError(t, ssz_snappy.EncodeAndWrite(stream, rawSSZ(make([]byte, size))))
			require.NoError(t, stream.CloseWrite())

			requireResponseCode(t, stream, byte(InvalidRequestPrefix))
		})
	}
}
