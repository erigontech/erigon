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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/libp2p/go-libp2p"
	libp2ppeer "github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/common/log/v3"
)

// dialedPeers returns real PeerHeads with n connected peers we dialed and none sampled.
func dialedPeers(t *testing.T, n int) (*p2p.PeerHeads, []libp2ppeer.ID) {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	heads := p2p.NewPeerHeads(local.Network())
	local.Network().Notify(heads)
	pids := make([]libp2ppeer.ID, n)
	for i := range pids {
		remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = remote.Close() })
		require.NoError(t, local.Connect(t.Context(), libp2ppeer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
		pids[i] = remote.ID()
	}
	return heads, pids
}

// peerHeadsAt returns real PeerHeads whose connected peers report the given head slots.
func peerHeadsAt(t *testing.T, headSlots ...uint64) *p2p.PeerHeads {
	t.Helper()
	heads, pids := dialedPeers(t, len(headSlots))
	for i, slot := range headSlots {
		heads.Observe(pids[i], heads.StartRequest(), slot, true)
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

	handler.peerHeads = peerHeadsAt(t, ahead, ahead, ahead, within)
	require.True(t, isSyncing(t, handler))
	require.Equal(t, http.StatusPartialContent, get(t, handler, "/eth/v1/node/health").Code)
	recorder := get(t, handler, "/eth/v1/validator/duties/proposer/0")
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Body.String(), errHeadBehindPeers.Error())

	handler.peerHeads = peerHeadsAt(t, ahead, ahead, within, within)
	require.False(t, isSyncing(t, handler), "half of the peers is not most of them")
	require.Equal(t, http.StatusOK, get(t, handler, "/eth/v1/node/health").Code)
	require.NotEqual(t, http.StatusServiceUnavailable, get(t, handler, "/eth/v1/validator/duties/proposer/0").Code)
}

func TestNoPeerHeadsKeepsTheNodeSynced(t *testing.T) {
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	handler.peerHeads, _ = dialedPeers(t, 5)
	require.False(t, isSyncing(t, handler))
}

// During a network-wide stall every peer reports an old head too, so the node keeps serving duties.
func TestStalledNetworkDoesNotMakeTheNodeSyncing(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	require.Greater(t, handler.ethClock.GetCurrentSlot(), postState.Slot()+10*handler.beaconChainCfg.SlotsPerEpoch)
	stalled := postState.Slot() + handler.beaconChainCfg.SlotsPerEpoch
	handler.peerHeads = peerHeadsAt(t, stalled, stalled, stalled, postState.Slot())

	require.False(t, isSyncing(t, handler))
	require.NotEqual(t, http.StatusServiceUnavailable, get(t, handler, "/eth/v1/validator/duties/proposer/0").Code)
}

func TestAFewSampledPeersDoNotMakeTheNodeSyncing(t *testing.T) {
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	ahead := postState.Slot() + (handler.beaconChainCfg.SlotsPerEpoch + 1)
	heads, pids := dialedPeers(t, 3)
	handler.peerHeads = heads
	refused := func() bool {
		syncing := isSyncing(t, handler)
		require.Equal(t, syncing, get(t, handler, "/eth/v1/node/health").Code == http.StatusPartialContent)
		require.Equal(t, syncing, get(t, handler, "/eth/v1/validator/duties/proposer/0").Code == http.StatusServiceUnavailable)
		return syncing
	}

	for i := range 2 {
		heads.Observe(pids[i], heads.StartRequest(), ahead, true)
		require.False(t, refused(), "%d sampled peers", i+1)
	}
	heads.Observe(pids[2], heads.StartRequest(), ahead, true)
	require.True(t, refused(), "3 sampled peers")

	heads.Observe(pids[2], heads.StartRequest(), 0, false)
	require.False(t, refused(), "a lost sample")
	heads.Observe(pids[2], heads.StartRequest(), ahead, true)
	require.True(t, refused(), "a restored sample")
}
