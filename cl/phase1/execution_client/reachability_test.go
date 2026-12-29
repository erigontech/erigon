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

package execution_client

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
)

func newTestRemoteClient(t *testing.T, port int) *ExecutionClientEngine {
	cfg := clparams.MainnetBeaconConfig
	cfg.SecondsPerSlot = 1
	cc, err := NewExecutionClientEngineRPC(make([]byte, 32), "127.0.0.1", port, &cfg)
	require.NoError(t, err)
	t.Cleanup(cc.Close)
	return cc
}

func serverPort(server *httptest.Server) int {
	return server.Listener.Addr().(*net.TCPAddr).Port
}

func callEL(ctx context.Context, cc *ExecutionClientEngine) error {
	var result string
	return cc.rpcClient.CallContext(ctx, &result, "eth_chainId")
}

func TestRemoteExecutionClientOffline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc := newTestRemoteClient(t, 0) // a dial to port 0 always fails
		require.False(t, cc.IsOffline())

		require.Error(t, callEL(t.Context(), cc))
		require.False(t, cc.IsOffline(), "one refused connection")

		time.Sleep(time.Second)
		require.False(t, cc.IsOffline(), "time without a new failure")

		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				_ = callEL(t.Context(), cc)
				_ = cc.IsOffline()
			})
		}
		wg.Wait()
		require.True(t, cc.IsOffline(), "refused connections over a slot")
	})
}

func TestRemoteExecutionClientResponseClearsOffline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	cc := newTestRemoteClient(t, serverPort(server))
	cc.reach.failed(time.Now().Add(-time.Minute), time.Now())
	require.True(t, cc.IsOffline())

	require.Error(t, callEL(t.Context(), cc))
	require.False(t, cc.IsOffline(), "any HTTP response")
}

func TestRemoteExecutionClientSlowResponseIsNotAFailure(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	cc := newTestRemoteClient(t, serverPort(server))

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, callEL(ctx, cc), context.DeadlineExceeded)
	require.Zero(t, cc.reach.unreachableFor())
}

func TestReachabilityUnreachableFor(t *testing.T) {
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }

	var r reachability
	require.Zero(t, r.unreachableFor())

	r.failed(at(5), at(7))
	r.failed(at(1), at(3))
	require.Equal(t, 6*time.Second, r.unreachableFor(), "out of order failures")

	r.responded(at(10))
	require.Zero(t, r.unreachableFor())

	r.failed(at(9), at(40))
	require.Zero(t, r.unreachableFor(), "dial started before the last response")

	r.failed(at(11), at(41))
	require.Equal(t, 30*time.Second, r.unreachableFor(), "one slow dial")

	r.responded(at(60))
	r.responded(at(50))
	r.failed(at(55), at(85))
	require.Zero(t, r.unreachableFor(), "an older response recorded late")
}

func TestReachabilityOldResponseKeepsNewerFailures(t *testing.T) {
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }

	var r reachability
	r.responded(at(60))
	r.failed(at(61), at(74))
	r.responded(at(50))
	require.Equal(t, 13*time.Second, r.unreachableFor())
}

func TestReachabilityResponseClearsOnlyEarlierFailures(t *testing.T) {
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }
	early := func(r *reachability) { r.failed(at(50), at(51)) }
	late := func(r *reachability) { r.failed(at(101), at(102)) }
	response := func(r *reachability) { r.responded(at(100)) }

	for name, events := range map[string][]func(*reachability){
		"in order":               {early, response, late},
		"response recorded last": {early, late, response},
		"early failure last":     {response, late, early},
	} {
		t.Run(name, func(t *testing.T) {
			var r reachability
			r.responded(at(0))
			for _, record := range events {
				record(&r)
			}
			require.Equal(t, time.Second, r.unreachableFor())
			r.failed(at(112), at(113))
			require.Equal(t, 12*time.Second, r.unreachableFor())
		})
	}
}

func TestReachabilityLongOutageIsBounded(t *testing.T) {
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }

	var r reachability
	for s := range 10 * maxTrackedFailures {
		r.failed(at(s), at(s+1))
	}
	require.Len(t, r.failures, maxTrackedFailures)
	require.Equal(t, 10*maxTrackedFailures*time.Second, r.unreachableFor())

	r.responded(at(10*maxTrackedFailures - 2))
	require.Equal(t, 2*time.Second, r.unreachableFor(), "a response recorded late")
}

func TestReachabilityBoundKeepsOutOfOrderFailure(t *testing.T) {
	now := time.Now()
	at := func(s int) time.Time { return now.Add(time.Duration(s) * time.Second) }

	var r reachability
	r.failed(at(12), at(13))
	r.failed(at(0), at(14))
	for range maxTrackedFailures {
		r.failed(at(12), at(13))
	}
	require.Equal(t, 14*time.Second, r.unreachableFor())
}

func TestRemoteExecutionClientUninstrumentedTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}))
	defer server.Close()
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })

	for name, transport := range map[string]http.RoundTripper{
		"custom round tripper": roundTripperFunc(original.RoundTrip),
		"zero value transport": &http.Transport{},
	} {
		t.Run(name, func(t *testing.T) {
			http.DefaultTransport = transport
			cc := newTestRemoteClient(t, serverPort(server))
			require.NoError(t, callEL(t.Context(), cc))
			require.False(t, cc.IsOffline())
		})
	}
}

func TestReachabilityIgnoresCanceledDial(t *testing.T) {
	var r reachability
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := r.dialContext((&net.Dialer{}).DialContext)(ctx, "tcp", "127.0.0.1:1")
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, r.failures)
}

func TestLocalAndUnconfiguredExecutionClientsAreNotOffline(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	local, err := NewExecutionClientEngineLocal(nil, chainreader.ChainReaderWriterEth1{}, nil, &cfg)
	require.NoError(t, err)
	require.False(t, local.IsOffline())

	remote, err := NewExecutionClientEngineRPC(make([]byte, 32), "127.0.0.1", 1, nil)
	require.NoError(t, err)
	defer remote.Close()
	remote.reach.failed(time.Unix(0, 0), time.Unix(60, 0))
	require.False(t, remote.IsOffline(), "no beacon config yet")
	remote.SetBeaconChainConfig(&cfg)
	require.True(t, remote.IsOffline())
}
