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

package main

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/prove/provepb"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	"github.com/erigontech/erigon/rpc"
)

// TestOwnAttesterReported: eez_attesterStatus reports on the attester of the
// node's own settlement.
func TestOwnAttesterReported(t *testing.T) {
	eez.Register()
	l2 := networks.Devnet.Config.L2.(*config.L2Config)
	server, _, err := serveEth([]rpc.API{{Namespace: "eth", Service: &chainService{id: l2.L1ChainID}}}, &httpcfg.HttpCfg{}, "http.api", log.New())
	require.NoError(t, err)
	node := l1.DialInProc(t.Context(), server, log.New())
	t.Cleanup(node.Close)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	own := eez.Attester{URL: "local", Address: crypto.PubkeyToAddress(key.PublicKey), ProofSystem: common.Address{1}}
	cfg := &eez.SequencerConfig{Composer: &eez.ComposerConfig{
		PosterKey: key, OwnAttester: &eez.OwnAttester{Attester: own, Key: key, VKey: common.Hash{2}},
		// The second attester's URL ends the settlement's setup.
		Attesters: []eez.Attester{own, {URL: "://"}},
	}}
	api := eezrpc.NewAPI()
	_, err = api.AttesterStatus(t.Context())
	require.ErrorIs(t, err, eezrpc.ErrNoAttester)
	_, _, err = newSettlement(t.Context(), networks.Devnet.Config, nil, cfg, node, nil, nil, nil, api, log.New())
	require.ErrorIs(t, err, eez.ErrConfig)
	status, err := api.AttesterStatus(t.Context())
	require.NoError(t, err)
	require.Equal(t, &own.Address, status.Attester)
}

// TestAttesterServer: the listener of this node's attester serves another
// composer's session from the node's start to its stop, and an address in
// use, another L1 or a wrong key keeps the node from starting.
func TestAttesterServer(t *testing.T) {
	eez.Register()
	chainConfig := networks.Devnet.Config
	l2 := chainConfig.L2.(*config.L2Config)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	taken, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := taken.Addr().String()
	endpoint, err := attester.NewEndpoint(attester.EndpointConfig{Listen: addr, Admission: attester.DefaultAdmission})
	require.NoError(t, err)
	server := func(l1ChainID uint64, address common.Address) *attesterServer {
		server, _, err := serveEth([]rpc.API{{Namespace: "eth", Service: &chainService{id: l1ChainID}}}, &httpcfg.HttpCfg{}, "http.api", log.New())
		require.NoError(t, err)
		node := l1.DialInProc(t.Context(), server, log.New())
		t.Cleanup(node.Close)
		own := &eez.OwnAttester{Attester: eez.Attester{Address: address, ProofSystem: common.Address{1}}, Key: key, VKey: common.Hash{2}, Endpoint: endpoint}
		return newAttesterServer(t.Context(), chainConfig, own, node, log.New())
	}
	signer := crypto.PubkeyToAddress(key.PublicKey)
	require.ErrorContains(t, server(l2.L1ChainID, signer).Start(), addr, "in use")
	require.NoError(t, taken.Close())
	require.ErrorIs(t, server(l2.L1ChainID+1, signer).Start(), eez.ErrConfig)
	require.ErrorIs(t, server(l2.L1ChainID, common.Address{3}).Start(), eez.ErrConfig)

	s := server(l2.L1ChainID, signer)
	require.NoError(t, s.Start())
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	stream, err := provepb.NewProverClient(conn).ProveStream(t.Context())
	require.NoError(t, err)
	zero := make([]byte, 32)
	require.NoError(t, stream.Send(&provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{RollupId: l2.RollupID, AnchorHash: zero, AnchorStateRoot: zero}}}))
	r, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetReady(), "%v", r)
	require.NoError(t, conn.Close())
	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	select {
	case err := <-stopped:
		require.NoError(t, err)
		select {
		case <-s.done:
		default:
			t.Fatal("stopped while still serving")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the listener does not stop")
	}
	free, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr)
	require.NoError(t, err)
	require.NoError(t, free.Close())
}
