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

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	libp2ppeer "github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/common/log/v3"
)

// dialedPeers returns real PeerHeads with n connected peers we dialed and none sampled.
func dialedPeers(t *testing.T, n int) (*p2p.PeerHeads, []libp2ppeer.ID) {
	t.Helper()
	heads, pids, _ := dialedPeersOf(t, n, true)
	return heads, pids
}

// dialedPeersOf is dialedPeers that also returns the local host. Without notify the test delivers
// the connection callbacks itself.
func dialedPeersOf(t *testing.T, n int, notify bool) (*p2p.PeerHeads, []libp2ppeer.ID, host.Host) {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	heads := p2p.NewPeerHeads(local.Network())
	if notify {
		local.Network().Notify(heads)
	}
	pids := make([]libp2ppeer.ID, n)
	for i := range pids {
		remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = remote.Close() })
		require.NoError(t, local.Connect(t.Context(), libp2ppeer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
		pids[i] = remote.ID()
	}
	return heads, pids, local
}

// peerHeadsAt returns real PeerHeads whose connected peers report the given head slots.
func peerHeadsAt(t *testing.T, headSlots ...uint64) *p2p.PeerHeads {
	t.Helper()
	heads, pids := dialedPeers(t, len(headSlots))
	for i, slot := range headSlots {
		heads.Observe(pids[i], heads.StartRequest(pids[i]), slot, true)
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

func TestPeerHeadsGivenToTheConstructorAreConsulted(t *testing.T) {
	const farAhead = 1 << 32
	_, _, _, _, _, handler, _, _, _, _ := setupTestingHandlerWithPeerHeads(t, clparams.BellatrixVersion, log.Root(), true, peerHeadsAt(t, farAhead, farAhead, farAhead))
	require.True(t, isSyncing(t, handler))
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
		heads.Observe(pids[i], heads.StartRequest(pids[i]), ahead, true)
		require.False(t, refused(), "%d sampled peers", i+1)
	}
	heads.Observe(pids[2], heads.StartRequest(pids[2]), ahead, true)
	require.True(t, refused(), "3 sampled peers")

	heads.Observe(pids[2], heads.StartRequest(pids[2]), 0, false)
	require.False(t, refused(), "a lost sample")
	heads.Observe(pids[2], heads.StartRequest(pids[2]), ahead, true)
	require.True(t, refused(), "a restored sample")
}

// reconnectScenario has three dialed peers, two more than an epoch ahead and the third at the local
// slot, so the node is syncing. The test delivers the connection callbacks itself.
type reconnectScenario struct {
	handler *ApiHandler
	heads   *p2p.PeerHeads
	local   host.Host
	third   libp2ppeer.ID
	localAt uint64
}

func newReconnectScenario(t *testing.T) *reconnectScenario {
	t.Helper()
	_, _, _, _, postState, handler, _, _, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	heads, pids, local := dialedPeersOf(t, 3, false)
	handler.peerHeads = heads
	sc := &reconnectScenario{
		handler: handler, heads: heads, local: local, third: pids[2], localAt: postState.Slot(),
	}
	for _, pid := range pids[:2] {
		heads.Observe(pid, heads.StartRequest(pid), sc.localAt+handler.beaconChainCfg.SlotsPerEpoch+1, true)
	}
	heads.Observe(sc.third, heads.StartRequest(sc.third), sc.localAt, true)
	require.True(t, isSyncing(t, handler), "the two peers ahead win")
	return sc
}

func (sc *reconnectScenario) closeThird(t *testing.T) network.Conn {
	t.Helper()
	closed := sc.local.Network().ConnsToPeer(sc.third)[0]
	require.NoError(t, sc.local.Network().ClosePeer(sc.third))
	return closed
}

func (sc *reconnectScenario) connectThird(t *testing.T) {
	t.Helper()
	addrs := sc.local.Peerstore().Addrs(sc.third)
	require.NoError(t, sc.local.Connect(t.Context(), libp2ppeer.AddrInfo{ID: sc.third, Addrs: addrs}))
}

func (sc *reconnectScenario) requireDutiesAvailableUntilFreshStatus(t *testing.T) {
	t.Helper()
	require.False(t, isSyncing(t, sc.handler), "the reconnected peer has no sample")
	duties := fmt.Sprintf("/eth/v1/validator/duties/proposer/%d", sc.localAt/sc.handler.beaconChainCfg.SlotsPerEpoch)
	require.Equal(t, http.StatusOK, get(t, sc.handler, duties).Code)
	require.Equal(t, http.StatusOK, get(t, sc.handler, "/eth/v1/node/health").Code)

	sc.heads.Observe(sc.third, sc.heads.StartRequest(sc.third), sc.localAt, true)
	require.True(t, isSyncing(t, sc.handler), "the fresh status brings the third sample back")
	require.Equal(t, http.StatusServiceUnavailable, get(t, sc.handler, duties).Code)
}

func TestReconnectBeforeDisconnectedCallbackDropsTheSample(t *testing.T) {
	sc := newReconnectScenario(t)
	closed := sc.closeThird(t)
	sc.connectThird(t)
	sc.heads.Disconnected(sc.local.Network(), closed)
	sc.requireDutiesAvailableUntilFreshStatus(t)
}

func TestStatusResultFromBeforeADisconnectIsIgnoredAfterReconnect(t *testing.T) {
	sc := newReconnectScenario(t)
	stale := sc.heads.StartRequest(sc.third)
	closed := sc.closeThird(t)
	sc.heads.Disconnected(sc.local.Network(), closed)
	sc.connectThird(t)
	sc.heads.Observe(sc.third, stale, sc.localAt, true)
	sc.requireDutiesAvailableUntilFreshStatus(t)
}
