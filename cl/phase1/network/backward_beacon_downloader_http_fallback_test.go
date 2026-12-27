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

package network

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
)

func TestBackwardBeaconDownloaderAsksPeersWhenBeaconAPILacksExpectedBlock(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	expected := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	expected.Block.Slot = 10
	expectedRoot, err := expected.Block.HashSSZ()
	require.NoError(t, err)
	other := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	other.Block.Slot = 9
	encodedOther, err := other.EncodeSSZ(nil)
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v2/beacon/blocks/9" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Eth-Consensus-Version", "phase0")
		_, _ = w.Write(encodedOther)
	}))
	defer server.Close()

	var peerRequests atomic.Int32
	downloader := &BackwardBeaconDownloader{
		expectedRoot:    expectedRoot,
		httpFallbackURL: server.URL,
		beaconCfg:       &cfg,
		reqInterval:     time.NewTicker(10 * time.Millisecond),
		requestBlocksByRange: func(context.Context, uint64, uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
			peerRequests.Add(1)
			return []*cltypes.SignedBeaconBlock{expected}, "peer", nil
		},
	}
	defer downloader.reqInterval.Stop()
	downloader.httpPreferred.Store(true)
	downloader.slotToDownload.Store(expected.Block.Slot)
	downloader.SetOnNewBlock(func(*cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) (bool, error) {
		return true, nil
	})

	require.NoError(t, downloader.RequestMore(t.Context()))
	require.Zero(t, peerRequests.Load())
	require.Zero(t, downloader.Processed())

	require.NoError(t, downloader.RequestMore(t.Context()))
	require.EqualValues(t, 1, peerRequests.Load())
	require.EqualValues(t, 1, downloader.Processed())
	require.True(t, downloader.Finished())
}
