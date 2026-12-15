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

package handshake

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/cl/p2p"
	communication2 "github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

const (
	headTestSlot  = 1000
	headTestPeer  = peer.ID("head-peer")
	headTestEpoch = 10
)

var headTestDigest = common.Bytes4{1, 2, 3, 4}

type outboundConn struct{ network.Conn }

func (outboundConn) IsClosed() bool { return false }
func (outboundConn) Stat() network.ConnStats {
	return network.ConnStats{Stats: network.Stats{Direction: network.DirOutbound}}
}

type connectedNetwork struct {
	network.Network
	connected []peer.ID
}

func fakeNetwork(pids ...peer.ID) connectedNetwork { return connectedNetwork{connected: pids} }

func (n connectedNetwork) Peers() []peer.ID { return n.connected }

func (n connectedNetwork) ConnsToPeer(peer.ID) []network.Conn {
	return []network.Conn{outboundConn{}}
}

func (n connectedNetwork) Connectedness(pid peer.ID) network.Connectedness {
	if slices.Contains(n.connected, pid) {
		return network.Connected
	}
	return network.NotConnected
}

type headTestEnv struct {
	handshaker  *HandShaker
	heads       *p2p.PeerHeads
	inDisparity bool
}

// newHeadTestEnv builds a handshaker whose clock is at headTestSlot, with headTestPeer connected.
func newHeadTestEnv(t *testing.T, epoch uint64, handler http.Handler) *headTestEnv {
	t.Helper()
	env := &headTestEnv{heads: p2p.NewPeerHeads(fakeNetwork(headTestPeer)), inDisparity: true}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().CurrentForkDigest().Return(headTestDigest, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(epoch).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(headTestSlot)).AnyTimes()
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).DoAndReturn(func(slot uint64) bool {
		return slot == headTestSlot+1 && env.inDisparity
	}).AnyTimes()
	peerDas := peerdasstatemock.NewMockPeerDasStateReader(gomock.NewController(t))
	peerDas.EXPECT().GetEarliestAvailableSlot().Return(uint64(0)).AnyTimes()
	env.handshaker = New(t.Context(), clock, &clparams.MainnetBeaconConfig, handler, peerDas, env.heads)
	return env
}

func statusReplyHandler(t *testing.T, topic string, status *cltypes.Status) http.Handler {
	body := encodedStatus(t, status, 0)
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("REQRESP-RESPONSE-CODE", "0")
		w.Header().Set("REQRESP-TOPIC", topic)
		_, _ = w.Write(body)
	})
}

func (e *headTestEnv) validate(ctx context.Context) {
	_, _ = e.handshaker.ValidatePeer(ctx, headTestPeer)
}

func (e *headTestEnv) recordedHead(slot uint64) bool {
	return e.heads.MostPeersAheadOf(slot-1) && !e.heads.MostPeersAheadOf(slot)
}

func TestValidatePeerRecordsTheHeadOfAValidReply(t *testing.T) {
	v1 := &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900}
	env := newHeadTestEnv(t, 0, statusReplyHandler(t, communication2.StatusProtocolV1, v1))
	env.validate(t.Context())
	require.True(t, env.recordedHead(900))

	earliest := uint64(5)
	v2 := &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 950, EarliestAvailableSlot: &earliest}
	env = newHeadTestEnv(t, clparams.MainnetBeaconConfig.FuluForkEpoch, statusReplyHandler(t, communication2.StatusProtocolV2, v2))
	env.validate(t.Context())
	require.True(t, env.recordedHead(950))
}

func TestValidatePeerRecordsOnlyAPlausibleHead(t *testing.T) {
	reply := func(slot uint64) http.Handler {
		return statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: slot})
	}
	env := newHeadTestEnv(t, 0, reply(headTestSlot+1))
	env.validate(t.Context())
	require.True(t, env.recordedHead(headTestSlot+1), "one slot ahead inside the clock disparity")

	env = newHeadTestEnv(t, 0, reply(headTestSlot+1))
	env.inDisparity = false
	env.validate(t.Context())
	require.False(t, env.heads.MostPeersAheadOf(0), "one slot ahead outside the clock disparity")

	env = newHeadTestEnv(t, 0, reply(headTestSlot+2))
	env.validate(t.Context())
	require.False(t, env.heads.MostPeersAheadOf(0))

	env = newHeadTestEnv(t, 0, reply(headTestSlot))
	env.validate(t.Context())
	require.True(t, env.recordedHead(headTestSlot))
}

func TestValidatePeerDeletesTheSampleOnAFailedObservation(t *testing.T) {
	good := statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900})
	tests := []struct {
		name    string
		handler http.Handler
		ctx     func() context.Context
	}{
		{
			name:    "digest mismatch",
			handler: statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: common.Bytes4{9}, HeadSlot: 900}),
		},
		{
			name:    "decode failure",
			handler: statusReplyHandler(t, communication2.StatusProtocolV2, &cltypes.Status{HeadSlot: 900}),
		},
		{
			name: "error response",
			handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "boom", http.StatusBadRequest)
			}),
		},
		{
			name:    "transport failure",
			handler: good,
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newHeadTestEnv(t, 0, good)
			env.validate(t.Context())
			require.True(t, env.recordedHead(900))

			env.handshaker.handler = tt.handler
			ctx := t.Context()
			if tt.ctx != nil {
				ctx = tt.ctx()
			}
			env.validate(ctx)
			require.False(t, env.heads.MostPeersAheadOf(0))
		})
	}
}
