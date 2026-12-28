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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	forkchoicemock "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func TestGetNodeHealthWhileSyncing(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	a := &ApiHandler{syncedData: synced_data.NewSyncedDataManager(&cfg, true)}
	require.True(t, a.syncedData.Syncing())

	for _, tc := range []struct {
		query string
		code  int
	}{
		{"", http.StatusPartialContent},
		{"?syncing_status=503", http.StatusServiceUnavailable},
		{"?syncing_status=599", 599},
		{"?syncing_status=42", http.StatusBadRequest},
		{"?syncing_status=600", http.StatusBadRequest},
		{"?syncing_status=", http.StatusBadRequest},
		{"?syncing_status=%zz", http.StatusBadRequest},
	} {
		name := tc.query
		if name == "" {
			name = "default"
		}
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/health"+tc.query, nil)
			require.NotPanics(t, func() { a.GetEthV1NodeHealth(rec, req) })
			require.Equal(t, tc.code, rec.Code)
		})
	}
}

func TestGetNodeHealthAcceptsInformationalSyncingStatus(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	a := &ApiHandler{syncedData: synced_data.NewSyncedDataManager(&cfg, true)}
	server := httptest.NewServer(http.HandlerFunc(a.GetEthV1NodeHealth))
	defer server.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/eth/v1/node/health?syncing_status=100", nil)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestGetNodeHealthWhenSynced(t *testing.T) {
	ctrl := gomock.NewController(t)
	syncedData := sync_mock_services.NewMockSyncedData(ctrl)
	syncedData.EXPECT().StateHead().Return(common.Hash{1}, uint64(10), true).AnyTimes()
	cfg := clparams.MainnetBeaconConfig
	a := &ApiHandler{syncedData: syncedData, beaconChainCfg: &cfg, forkchoiceStore: &forkchoicemock.ForkChoiceStorageMock{}}

	for _, tc := range []struct {
		query string
		code  int
	}{
		{"", http.StatusOK},
		{"?syncing_status=503", http.StatusOK},
		{"?syncing_status=42", http.StatusBadRequest},
		{"?syncing_status=", http.StatusBadRequest},
		{"?syncing_status=%zz", http.StatusBadRequest},
	} {
		name := tc.query
		if name == "" {
			name = "default"
		}
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/health"+tc.query, nil)
			a.GetEthV1NodeHealth(rec, req)
			require.Equal(t, tc.code, rec.Code)
		})
	}
}

type offlineReportingEngine struct {
	execution_client.ExecutionEngine
	offline bool
}

func (e offlineReportingEngine) IsOffline() bool { return e.offline }

func TestNodeStatusOptimisticAndExecutionOffline(t *testing.T) {
	for _, tc := range []struct {
		name       string
		optimistic bool
		engine     func(*gomock.Controller) execution_client.ExecutionEngine
		offline    bool
	}{
		{name: "no engine"},
		{name: "optimistic head", optimistic: true},
		{name: "engine without offline report", engine: func(ctrl *gomock.Controller) execution_client.ExecutionEngine {
			return execution_client.NewMockExecutionEngine(ctrl)
		}},
		{name: "direct engine", engine: func(*gomock.Controller) execution_client.ExecutionEngine {
			return &execution_client.ExecutionClientDirect{}
		}},
		{name: "online engine", engine: func(*gomock.Controller) execution_client.ExecutionEngine {
			return offlineReportingEngine{}
		}},
		{name: "offline engine", offline: true, engine: func(*gomock.Controller) execution_client.ExecutionEngine {
			return offlineReportingEngine{offline: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			syncedData := sync_mock_services.NewMockSyncedData(ctrl)
			syncedData.EXPECT().StateHead().Return(common.Hash{1}, uint64(10), true).AnyTimes()
			syncedData.EXPECT().HeadSlot().Return(uint64(10)).AnyTimes()
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentSlot().Return(uint64(10)).AnyTimes()
			cfg := clparams.MainnetBeaconConfig
			a := &ApiHandler{
				ethClock:        clock,
				syncedData:      syncedData,
				beaconChainCfg:  &cfg,
				forkchoiceStore: &forkchoicemock.ForkChoiceStorageMock{IsHeadOptimisticVal: tc.optimistic},
			}
			if tc.engine != nil {
				a.engine = tc.engine(ctrl)
			}

			resp, err := a.GetEthV1NodeSyncing(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/syncing", http.NoBody))
			require.NoError(t, err)
			data := resp.Data.(map[string]any)
			require.Equal(t, false, data["is_syncing"])
			require.Equal(t, tc.optimistic, data["is_optimistic"])
			require.Equal(t, tc.offline, data["el_offline"])

			defaultCode, customCode := http.StatusOK, http.StatusOK
			if tc.optimistic || tc.offline {
				defaultCode, customCode = http.StatusPartialContent, http.StatusServiceUnavailable
			}
			for query, code := range map[string]int{"": defaultCode, "?syncing_status=503": customCode} {
				rec := httptest.NewRecorder()
				a.GetEthV1NodeHealth(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/node/health"+query, nil))
				require.Equal(t, code, rec.Code, query)
			}
		})
	}
}
