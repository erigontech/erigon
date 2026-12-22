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

package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	das_state_mock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/sentinel"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/service"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

type identitySentinelClient struct {
	sentinelproto.SentinelClient
	enr string
}

func (c identitySentinelClient) Identity(context.Context, *sentinelproto.EmptyMessage, ...grpc.CallOption) (*sentinelproto.IdentityResponse, error) {
	return &sentinelproto.IdentityResponse{
		Enr:      c.enr,
		Metadata: &sentinelproto.Metadata{Seq: 6, Attnets: "0000000000030000", Syncnets: "0f"},
	}, nil
}

func identityMetadataJSON(t *testing.T, currentEpoch uint64) string {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0
	cfg.FuluForkEpoch = 10
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 10, 11, 12

	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().Return(currentEpoch).AnyTimes()
	netCfg := clparams.NetworkConfigs[chainspec.MainnetChainID]
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	var record enr.Record
	record.Set(enr.WithEntry(netCfg.CgcKey, uint64(7)))
	record.SetSeq(6)
	require.NoError(t, enode.SignV4(&record, key))
	node, err := enode.New(enode.ValidSchemes, &record)
	require.NoError(t, err)
	a := &ApiHandler{sentinel: identitySentinelClient{enr: node.String()}, beaconChainCfg: &cfg, netConfig: &netCfg, ethClock: clock}
	resp, err := a.GetEthV1NodeIdentity(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/identity", http.NoBody))
	require.NoError(t, err)
	metadata, err := json.Marshal(resp.Data.(map[string]any)["metadata"])
	require.NoError(t, err)
	return string(metadata)
}

func TestNodeIdentityMetadataFollowsSpecFormat(t *testing.T) {
	for _, epoch := range []uint64{10, 11} {
		require.JSONEq(t,
			`{"seq_number":"6","attnets":"0x0000000000030000","syncnets":"0x0f","custody_group_count":"7"}`,
			identityMetadataJSON(t, epoch))
	}
}

func TestNodeIdentityMetadataOmitsCustodyGroupCountBeforeFulu(t *testing.T) {
	require.JSONEq(t,
		`{"seq_number":"6","attnets":"0x0000000000030000","syncnets":"0x0f"}`,
		identityMetadataJSON(t, 9))
}

func TestNodeIdentityMasksStaleSubnetsAtPQ(t *testing.T) {
	require.JSONEq(t, `{"seq_number":"6","attnets":"0x0000000000000000","custody_group_count":"7"}`,
		identityMetadataJSON(t, 12))
}

func TestNodeIdentityAtPQ(t *testing.T) {
	t.Run("genesis", func(t *testing.T) { testNodeIdentityAtPQ(t, 0) })
	t.Run("activation", func(t *testing.T) { testNodeIdentityAtPQ(t, 1) })
}

func testNodeIdentityAtPQ(t *testing.T, pqEpoch uint64) {
	netCfg, cfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	netCfg.BootNodes = nil
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0, pqEpoch
	cfg.BlobSchedule, cfg.GasLimitSchedule = nil, nil
	cfg.InitializeForkSchedule()
	genesis := time.Now().Unix()
	var now atomic.Int64
	now.Store(genesis)
	clock := eth_clock.NewEthereumClockWithNow(uint64(genesis), common.Hash{}, cfg, func() time.Time {
		return time.Unix(now.Load(), 0)
	})
	setup := &sentinel.SentinelConfig{P2PConfig: p2p.P2PConfig{
		NetworkConfig: netCfg, BeaconConfig: cfg, IpAddr: "127.0.0.1", TmpDir: t.TempDir(),
		NoDiscovery: true, SubscribeAllTopics: true, MaxPeerCount: 10,
	}}
	pm, err := p2p.NewP2Pmanager(t.Context(), &setup.P2PConfig, log.New(), clock)
	require.NoError(t, err)
	t.Cleanup(func() {
		pm.Host().Close()
		pm.UDPv5Listener().Close()
		pm.UDPv5Listener().LocalNode().Database().Close()
	})
	ctrl := gomock.NewController(t)
	reader := das_state_mock.NewMockPeerDasStateReader(ctrl)
	reader.EXPECT().GetAdvertisedCgc().Return(uint64(8)).AnyTimes()
	reader.EXPECT().GetEarliestAvailableSlot().Return(uint64(0)).AnyTimes()
	s, err := sentinel.New(t.Context(), setup, clock, nil, nil, nil, log.New(), nil, nil, reader, pm)
	require.NoError(t, err)
	t.Cleanup(s.Stop)
	_, err = s.Start()
	require.NoError(t, err)
	if pqEpoch == 0 {
		require.Contains(t, pm.Host().Mux().Protocols(), protocol.ID(communication.MetadataProtocolV4))
	}
	s.LocalNode().Set(enr.WithEntry(netCfg.CgcKey, uint64(8)))
	client := direct.NewSentinelClientDirect(service.NewSentinelServer(t.Context(), s, log.New()))
	a := &ApiHandler{sentinel: client, beaconChainCfg: cfg, netConfig: netCfg, ethClock: clock}
	if pqEpoch > 0 {
		before, err := client.Identity(t.Context(), &sentinelproto.EmptyMessage{})
		require.NoError(t, err)
		require.Equal(t, "0f", before.Metadata.Syncnets)
		require.Equal(t, "ffffffffffffffff", before.Metadata.Attnets)
		now.Store(clock.GetSlotTime(pqEpoch * cfg.SlotsPerEpoch).Unix())
	}
	resp, err := a.GetEthV1NodeIdentity(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/identity", http.NoBody))
	require.NoError(t, err)
	data := resp.Data.(map[string]any)
	node, err := enode.Parse(enode.ValidSchemes, data["enr"].(string))
	require.NoError(t, err)
	require.True(t, enr.IsNotFound(node.Load(enr.WithEntry(netCfg.SyncCommsSubnetKey, new([1]byte)))))
	var attnets [8]byte
	require.NoError(t, node.Load(enr.WithEntry(netCfg.AttSubnetKey, &attnets)))
	require.Equal(t, [8]byte{0xff, 0xff}, attnets)
	_, _, _, _, metadata := s.Identity()
	require.Nil(t, metadata.Syncnets)
	require.Equal(t, attnets, metadata.Attnets)
	require.Equal(t, uint64(8), *metadata.CustodyGroupCount)
	require.Equal(t, map[string]any{
		"seq_number": strconv.FormatUint(node.Seq(), 10), "attnets": "0xffff000000000000", "custody_group_count": "8",
	}, data["metadata"])
	s.LocalNode().Set(enr.WithEntry(netCfg.CgcKey, uint64(9)))
	resp, err = a.GetEthV1NodeIdentity(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/identity", http.NoBody))
	require.NoError(t, err)
	require.Equal(t, "9", resp.Data.(map[string]any)["metadata"].(map[string]any)["custody_group_count"])
}
