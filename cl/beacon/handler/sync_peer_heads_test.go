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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/libp2p/go-libp2p/core/network"
	libp2ppeer "github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/common/log/v3"
)

type outboundConn struct{ network.Conn }

func (outboundConn) IsClosed() bool { return false }
func (outboundConn) Stat() network.ConnStats {
	return network.ConnStats{Stats: network.Stats{Direction: network.DirOutbound}}
}

type connectedPeers struct {
	network.Network
	peers []libp2ppeer.ID
}

func (n connectedPeers) Peers() []libp2ppeer.ID { return n.peers }

func (n connectedPeers) ConnsToPeer(libp2ppeer.ID) []network.Conn {
	return []network.Conn{outboundConn{}}
}

func (n connectedPeers) Connectedness(libp2ppeer.ID) network.Connectedness {
	return network.Connected
}

// peerHeadsAt returns real PeerHeads whose connected peers report the given head slots.
func peerHeadsAt(headSlots ...uint64) *p2p.PeerHeads {
	pids := make([]libp2ppeer.ID, len(headSlots))
	for i := range headSlots {
		pids[i] = libp2ppeer.ID(fmt.Sprintf("peer-%d", i))
	}
	heads := p2p.NewPeerHeads(connectedPeers{peers: pids})
	for i, slot := range headSlots {
		heads.Observe(pids[i], slot, true)
	}
	return heads
}

func get(t *testing.T, handler *ApiHandler, path string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	return recorder
}

func isSyncing(t *testing.T, handler *ApiHandler) bool {
	t.Helper()
	recorder := get(t, handler, "/eth/v1/node/syncing")
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var body struct {
		Data struct {
			IsSyncing bool `json:"is_syncing"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	return body.Data.IsSyncing
}

func TestMostPeersAheadMakesTheNodeSyncing(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ahead := postState.Slot() + (handler.beaconChainCfg.SlotsPerEpoch + 1)
	within := postState.Slot() + handler.beaconChainCfg.SlotsPerEpoch

	handler.peerHeads = peerHeadsAt(ahead, ahead, ahead, within)
	require.True(t, isSyncing(t, handler))
	require.Equal(t, http.StatusPartialContent, get(t, handler, "/eth/v1/node/health").Code)
	recorder := get(t, handler, "/eth/v1/validator/duties/proposer/0")
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), errHeadBehindPeers.Error())

	handler.peerHeads = peerHeadsAt(ahead, ahead, within, within)
	require.False(t, isSyncing(t, handler), "half of the peers is not most of them")
	require.Equal(t, http.StatusOK, get(t, handler, "/eth/v1/node/health").Code)
	require.NotEqual(t, http.StatusServiceUnavailable, get(t, handler, "/eth/v1/validator/duties/proposer/0").Code)
}

func TestNoPeerHeadsKeepsTheNodeSynced(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.False(t, isSyncing(t, handler))
}

// During a network-wide stall every peer reports an old head too, so the node keeps serving duties.
func TestStalledNetworkDoesNotMakeTheNodeSyncing(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.Greater(t, handler.ethClock.GetCurrentSlot(), postState.Slot()+10*handler.beaconChainCfg.SlotsPerEpoch)
	stalled := postState.Slot() + handler.beaconChainCfg.SlotsPerEpoch
	handler.peerHeads = peerHeadsAt(stalled, stalled, stalled, postState.Slot())

	require.False(t, isSyncing(t, handler))
	require.NotEqual(t, http.StatusServiceUnavailable, get(t, handler, "/eth/v1/validator/duties/proposer/0").Code)
}
