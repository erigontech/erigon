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
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/cl/p2p"
	communication2 "github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

const (
	headTestSlot  = 1000
	headTestPeers = 3
)

var (
	headTestDigest = common.Bytes4{1, 2, 3, 4}
	pastDigest     = common.Bytes4{5, 6, 7, 8}
)

type headTestEnv struct {
	handshaker  *HandShaker
	heads       *p2p.PeerHeads
	peers       []peer.ID
	epoch       atomic.Uint64
	forkDigest  func(epoch uint64) common.Bytes4
	inDisparity bool
}

// newHeadTestEnv builds a handshaker whose clock is at headTestSlot, with headTestPeers peers we dialed.
func newHeadTestEnv(t *testing.T, epoch uint64, handler http.Handler) *headTestEnv {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	env := &headTestEnv{
		heads:       p2p.NewPeerHeads(local.Network()),
		forkDigest:  func(uint64) common.Bytes4 { return headTestDigest },
		inDisparity: true,
	}
	local.Network().Notify(env.heads)
	for range headTestPeers {
		remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = remote.Close() })
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
		env.peers = append(env.peers, remote.ID())
	}
	env.epoch.Store(epoch)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
		return env.forkDigest(epoch), nil
	}).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(env.epoch.Load).AnyTimes()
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
	return replyHandler(topic, encodedStatus(t, status, 0))
}

// validate reports whether every peer was valid.
func (e *headTestEnv) validate(ctx context.Context) bool {
	all := true
	for _, pid := range e.peers {
		all = e.validatePeer(ctx, pid) && all
	}
	return all
}

func (e *headTestEnv) validatePeer(ctx context.Context, pid peer.ID) bool {
	valid, _ := e.handshaker.ValidatePeer(ctx, pid)
	return valid
}

func (e *headTestEnv) recordedHead(slot uint64) bool {
	return e.heads.MostPeersAheadOf(slot-1) && !e.heads.MostPeersAheadOf(slot)
}

func TestValidatePeerRecordsTheHeadOfAValidReply(t *testing.T) {
	v1 := &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900}
	env := newHeadTestEnv(t, 0, statusReplyHandler(t, communication2.StatusProtocolV1, v1))
	require.True(t, env.validate(t.Context()))
	require.True(t, env.recordedHead(900))

	earliest := uint64(5)
	v2 := &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 950, EarliestAvailableSlot: &earliest}
	env = newHeadTestEnv(t, clparams.MainnetBeaconConfig.FuluForkEpoch, statusReplyHandler(t, communication2.StatusProtocolV2, v2))
	require.True(t, env.validate(t.Context()))
	require.True(t, env.recordedHead(950))
}

func TestValidatePeerRecordsOnlyAPlausibleHead(t *testing.T) {
	reply := func(slot uint64) http.Handler {
		return statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: slot})
	}
	env := newHeadTestEnv(t, 0, reply(headTestSlot+1))
	require.True(t, env.validate(t.Context()))
	require.True(t, env.recordedHead(headTestSlot+1), "one slot ahead inside the clock disparity")

	env = newHeadTestEnv(t, 0, reply(headTestSlot+1))
	env.inDisparity = false
	require.True(t, env.validate(t.Context()), "the reply is valid, its head is only not recorded")
	require.False(t, env.heads.MostPeersAheadOf(0), "one slot ahead outside the clock disparity")

	env = newHeadTestEnv(t, 0, reply(headTestSlot+2))
	require.True(t, env.validate(t.Context()))
	require.False(t, env.heads.MostPeersAheadOf(0))

	env = newHeadTestEnv(t, 0, reply(headTestSlot))
	require.True(t, env.validate(t.Context()))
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
			require.True(t, env.validate(t.Context()))
			require.True(t, env.recordedHead(900))

			env.handshaker.handler = tt.handler
			ctx := t.Context()
			if tt.ctx != nil {
				ctx = tt.ctx()
			}
			require.False(t, env.validatePeer(ctx, env.peers[0]))
			require.False(t, env.heads.MostPeersAheadOf(0), "the sample of the peer is gone")
		})
	}
}

func TestValidatePeerIgnoresAnOlderResult(t *testing.T) {
	good := statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900})
	failing := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusBadRequest)
	})
	tests := []struct {
		name       string
		old, newer http.Handler
		wantSample bool
	}{
		{name: "late failure", old: failing, newer: good, wantSample: true},
		{name: "late success", old: good, newer: failing, wantSample: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newHeadTestEnv(t, 0, good)
			require.True(t, env.validate(t.Context()))
			require.True(t, env.recordedHead(900))

			held, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			env.handshaker.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Header.Get("REQRESP-PEER-ID") != env.peers[0].String():
					good.ServeHTTP(w, r)
				case calls.Add(1) == 1:
					close(held)
					<-release
					tt.old.ServeHTTP(w, r)
				default:
					tt.newer.ServeHTTP(w, r)
				}
			})
			oldDone := make(chan struct{})
			go func() {
				defer close(oldDone)
				env.validatePeer(t.Context(), env.peers[0])
			}()
			<-held
			env.validatePeer(t.Context(), env.peers[0])
			close(release)
			<-oldDone

			require.Equal(t, tt.wantSample, env.recordedHead(900))
		})
	}
}

func TestStatusRequestCarriesTheForkDigestOfTheCurrentEpoch(t *testing.T) {
	fuluEpoch := clparams.MainnetBeaconConfig.FuluForkEpoch
	var v2Body, v1Body []byte
	capture := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v2Body = encodedBody(t, r)
		v1Body = fallbackBody(t, r)
		reply := &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900, EarliestAvailableSlot: new(uint64)}
		statusReplyHandler(t, communication2.StatusProtocolV2, reply).ServeHTTP(w, r)
	})
	env := newHeadTestEnv(t, fuluEpoch-1, capture)
	env.forkDigest = func(epoch uint64) common.Bytes4 {
		if epoch < fuluEpoch {
			return pastDigest
		}
		return headTestDigest
	}
	env.handshaker.SetStatus(&cltypes.Status{ForkDigest: pastDigest, HeadSlot: 900})
	env.epoch.Store(fuluEpoch)

	env.validatePeer(t.Context(), env.peers[0])

	v2 := &cltypes.Status{EarliestAvailableSlot: new(uint64)}
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(v2Body), v2, clparams.FuluVersion))
	require.Equal(t, [4]byte(headTestDigest), v2.ForkDigest)
	v1 := &cltypes.Status{}
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(v1Body), v1, clparams.Phase0Version))
	require.Equal(t, [4]byte(headTestDigest), v1.ForkDigest)
}

func TestValidatePeerAcceptsAReplyFromAfterTheFork(t *testing.T) {
	var env *headTestEnv
	env = newHeadTestEnv(t, 0, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		env.epoch.Store(1)
		statusReplyHandler(t, communication2.StatusProtocolV1, &cltypes.Status{ForkDigest: headTestDigest, HeadSlot: 900}).ServeHTTP(w, r)
	}))
	env.forkDigest = func(epoch uint64) common.Bytes4 {
		if epoch == 0 {
			return pastDigest
		}
		return headTestDigest
	}

	require.True(t, env.validatePeer(t.Context(), env.peers[0]))
}

func encodedBody(t *testing.T, r *http.Request) []byte {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	return body
}

func fallbackBody(t *testing.T, r *http.Request) []byte {
	t.Helper()
	body, err := hex.DecodeString(r.Header.Get("REQRESP-FALLBACK-BODY"))
	require.NoError(t, err)
	return body
}
