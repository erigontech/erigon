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
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func expectedBalancesDataJSON(indices []uint64, balances []uint64) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, idx := range indices {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"index":"`)
		b.WriteString(strconv.FormatUint(idx, 10))
		b.WriteString(`","balance":"`)
		b.WriteString(strconv.FormatUint(balances[idx], 10))
		b.WriteString(`"}`)
	}
	b.WriteByte(']')
	return b.String()
}

func expectedBalancesResponseJSON(dataJSON string, optimistic, finalized bool) string {
	return fmt.Sprintf(`{"data":%s,"execution_optimistic":%t,"finalized":%t}`+"\n", dataJSON, optimistic, finalized)
}

func serveBeaconResponse(t *testing.T, resp *beaconhttp.BeaconResponse) *httptest.ResponseRecorder {
	t.Helper()
	h := beaconhttp.HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
		return resp, nil
	})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec
}

func TestValidatorBalancesHTTPGetAndPostExactBytes(t *testing.T) {
	_, _, _, _, postState, h, _, syncedData, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	head, err := postState.Copy()
	require.NoError(t, err)
	require.GreaterOrEqual(t, head.ValidatorLength(), 6)
	head.Balances().Set(0, 0)
	head.Balances().Set(1, 1)
	head.Balances().Set(2, math.MaxInt64)
	head.Balances().Set(3, math.MaxUint64)
	require.NoError(t, syncedData.(*synced_data.SyncedDataManager).OnHeadState(head))

	allBalances := make([]uint64, head.Balances().Length())
	allIndices := make([]uint64, len(allBalances))
	for i := range allBalances {
		allBalances[i] = head.Balances().Get(i)
		allIndices[i] = uint64(i)
	}
	pubkey2 := fmt.Sprintf("0x%x", head.Validators().Get(2).PublicKey())

	for _, optimistic := range []bool{false, true} {
		fcu.IsRootOptimisticVal = optimistic
		for _, tc := range []struct {
			name        string
			method      string
			path        string
			body        string
			wantIndices []uint64
		}{
			{
				name:        "GET unfiltered",
				method:      http.MethodGet,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				wantIndices: allIndices,
			},
			{
				name:        "POST empty filter array",
				method:      http.MethodPost,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				body:        `[]`,
				wantIndices: allIndices,
			},
			{
				name:        "POST without a body",
				method:      http.MethodPost,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				wantIndices: allIndices,
			},
			{
				name:        "POST whitespace body",
				method:      http.MethodPost,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				body:        " \n",
				wantIndices: allIndices,
			},
			{
				name:        "GET filtered unsorted duplicates and out of bounds",
				method:      http.MethodGet,
				path:        "/eth/v1/beacon/states/head/validator_balances?id=5,1,5,3,1,999999," + pubkey2,
				wantIndices: []uint64{1, 2, 3, 5},
			},
			{
				name:        "POST filtered unsorted duplicates and out of bounds",
				method:      http.MethodPost,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				body:        fmt.Sprintf(`["5","1","5","3","1","999999",%q]`, pubkey2),
				wantIndices: []uint64{1, 2, 3, 5},
			},
			{
				name:        "GET all out of bounds",
				method:      http.MethodGet,
				path:        "/eth/v1/beacon/states/head/validator_balances?id=999999",
				wantIndices: nil,
			},
			{
				name:        "POST all out of bounds",
				method:      http.MethodPost,
				path:        "/eth/v1/beacon/states/head/validator_balances",
				body:        `["999999","1000000"]`,
				wantIndices: nil,
			},
		} {
			t.Run(fmt.Sprintf("optimistic=%t/%s", optimistic, tc.name), func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(tc.body))
				rec := httptest.NewRecorder()
				h.mux.ServeHTTP(rec, req)

				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
				want := expectedBalancesResponseJSON(expectedBalancesDataJSON(tc.wantIndices, allBalances), optimistic, false)
				require.Equal(t, want, rec.Body.String())
			})
		}
	}

	t.Run("content negotiation and SSZ rejection", func(t *testing.T) {
		fcu.IsRootOptimisticVal = false
		want := expectedBalancesResponseJSON(expectedBalancesDataJSON([]uint64{0}, allBalances), false, false)

		reqSSZ := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validator_balances?id=0", http.NoBody)
		reqSSZ.Header.Set("Accept", "application/octet-stream")
		recSSZ := httptest.NewRecorder()
		h.mux.ServeHTTP(recSSZ, reqSSZ)
		require.Equal(t, http.StatusNotAcceptable, recSSZ.Code)
		require.Contains(t, recSSZ.Body.String(), "content type must include application/json, got application/octet-stream")

		reqWeighted := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validator_balances?id=0", http.NoBody)
		reqWeighted.Header.Set("Accept", "application/octet-stream;q=1, application/json;q=0.9")
		recWeighted := httptest.NewRecorder()
		h.mux.ServeHTTP(recWeighted, reqWeighted)
		require.Equal(t, http.StatusOK, recWeighted.Code)
		require.Equal(t, "application/json", recWeighted.Header().Get("Content-Type"))
		require.Equal(t, want, recWeighted.Body.String())

		reqBad := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validator_balances?id=0", http.NoBody)
		reqBad.Header.Set("Accept", "text/plain")
		recBad := httptest.NewRecorder()
		h.mux.ServeHTTP(recBad, reqBad)
		require.Equal(t, http.StatusNotAcceptable, recBad.Code)
	})
}

func TestResponseValidatorsBalancesEdgeCasesAndDirectMarshal(t *testing.T) {
	t.Run("empty list unfiltered and filtered", func(t *testing.T) {
		empty := solid.NewUint64ListSSZ(4)
		for _, filter := range [][]uint64{nil, {0, 1}} {
			resp := responseValidatorsBalances(filter, empty, true, false)
			rec := serveBeaconResponse(t, resp)
			require.Equal(t, http.StatusOK, rec.Code)
			want := expectedBalancesResponseJSON("[]", false, true)
			require.Equal(t, want, rec.Body.String())

			dataBytes, err := json.Marshal(resp.Data)
			require.NoError(t, err)
			require.Equal(t, "[]", string(dataBytes))

			respBytes, err := json.Marshal(resp)
			require.NoError(t, err)
			require.Equal(t, strings.TrimSuffix(want, "\n"), string(respBytes))
		}
	})

	t.Run("max uint64 and flag combinations", func(t *testing.T) {
		raw := []uint64{0, 1, 32_000_000_000, math.MaxInt64, math.MaxUint64}
		balances := solid.NewUint64ListSSZFromSlice(len(raw), raw)
		for _, finalized := range []bool{false, true} {
			for _, optimistic := range []bool{false, true} {
				resp := responseValidatorsBalances(nil, balances, finalized, optimistic)
				rec := serveBeaconResponse(t, resp)
				require.Equal(t, http.StatusOK, rec.Code)
				wantData := expectedBalancesDataJSON([]uint64{0, 1, 2, 3, 4}, raw)
				want := expectedBalancesResponseJSON(wantData, optimistic, finalized)
				require.Equal(t, want, rec.Body.String())

				dataBytes, err := json.Marshal(resp.Data)
				require.NoError(t, err)
				require.Equal(t, wantData, string(dataBytes))

				respBytes, err := json.Marshal(resp)
				require.NoError(t, err)
				require.Equal(t, strings.TrimSuffix(want, "\n"), string(respBytes))
			}
		}
	})

	t.Run("version and extra metadata", func(t *testing.T) {
		raw := []uint64{10, 20}
		balances := solid.NewUint64ListSSZFromSlice(len(raw), raw)
		respWithVersion := responseValidatorsBalances([]uint64{1}, balances, true, false).WithVersion(clparams.DenebVersion)
		recV := serveBeaconResponse(t, respWithVersion)
		require.Equal(t, http.StatusOK, recV.Code)
		require.Equal(t, "deneb", recV.Header().Get("Eth-Consensus-Version"))
		wantV := `{"data":[{"index":"1","balance":"20"}],"execution_optimistic":false,"finalized":true,"version":"deneb"}` + "\n"
		require.Equal(t, wantV, recV.Body.String())

		respWithExtra := responseValidatorsBalances([]uint64{1}, balances, true, false).With("custom_flag", 42)
		recE := serveBeaconResponse(t, respWithExtra)
		require.Equal(t, http.StatusOK, recE.Code)
		wantE := `{"custom_flag":42,"data":[{"index":"1","balance":"20"}],"execution_optimistic":false,"finalized":true}` + "\n"
		require.Equal(t, wantE, recE.Body.String())
	})

	t.Run("large unfiltered and filtered exceed stream flush threshold", func(t *testing.T) {
		const count = 10_000
		raw := make([]uint64, count)
		allIndices := make([]uint64, count)
		balances := solid.NewUint64ListSSZ(count)
		for i := range count {
			v := uint64(32_000_000_000) + uint64(i)
			if i == count-1 {
				v = math.MaxUint64
			}
			raw[i] = v
			allIndices[i] = uint64(i)
			balances.Append(v)
		}

		respAll := responseValidatorsBalances(nil, balances, false, true)
		recAll := serveBeaconResponse(t, respAll)
		require.Equal(t, http.StatusOK, recAll.Code)
		wantAll := expectedBalancesResponseJSON(expectedBalancesDataJSON(allIndices, raw), true, false)
		require.Greater(t, len(wantAll), jsonstream.FlushThreshold)
		require.Equal(t, wantAll, recAll.Body.String())

		filter := append([]uint64{count - 1, 7, 7, 5000, count + 10}, allIndices[1:]...)
		respFiltered := responseValidatorsBalances(filter, balances, true, false)
		recFiltered := serveBeaconResponse(t, respFiltered)
		require.Equal(t, http.StatusOK, recFiltered.Code)
		wantFiltered := expectedBalancesResponseJSON(expectedBalancesDataJSON(allIndices[1:], raw), false, true)
		require.Greater(t, len(wantFiltered), jsonstream.FlushThreshold)
		require.Equal(t, wantFiltered, recFiltered.Body.String())
	})
}

func TestResponseValidatorsBalancesStateMutationAfterReturn(t *testing.T) {
	raw := []uint64{100, 200, 300, 400}
	balances := solid.NewUint64ListSSZFromSlice(8, raw)

	respAll := responseValidatorsBalances(nil, balances, false, false)
	respFiltered := responseValidatorsBalances([]uint64{3, 1, 3}, balances, true, true)

	balances.Set(0, 999)
	balances.Set(1, 888)
	balances.Set(2, 777)
	balances.Set(3, 666)
	balances.Append(555)
	balances.Clear()

	wantAll := expectedBalancesResponseJSON(expectedBalancesDataJSON([]uint64{0, 1, 2, 3}, raw), false, false)
	recAll := serveBeaconResponse(t, respAll)
	require.Equal(t, wantAll, recAll.Body.String())

	marshaledAll, err := json.Marshal(respAll)
	require.NoError(t, err)
	require.Equal(t, strings.TrimSuffix(wantAll, "\n"), string(marshaledAll))

	wantFiltered := expectedBalancesResponseJSON(expectedBalancesDataJSON([]uint64{1, 3}, raw), true, true)
	recFiltered := serveBeaconResponse(t, respFiltered)
	require.Equal(t, wantFiltered, recFiltered.Body.String())
}

type balanceCountingFailingWriter struct {
	header http.Header
	writes int
	failAt int
}

func (w *balanceCountingFailingWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *balanceCountingFailingWriter) WriteHeader(int) {}

func (w *balanceCountingFailingWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.failAt > 0 && w.writes >= w.failAt {
		return 0, io.ErrClosedPipe
	}
	return len(p), nil
}

func TestResponseValidatorsBalancesFailingWriter(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
	}{
		{name: "small", count: 8},
		{name: "large", count: 10_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			balances := solid.NewUint64ListSSZ(tc.count)
			for i := range tc.count {
				balances.Append(32_000_000_000 + uint64(i))
			}
			resp := responseValidatorsBalances(nil, balances, false, false)
			h := beaconhttp.HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
				return resp, nil
			})
			fw := &balanceCountingFailingWriter{failAt: 1}
			h(fw, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
			require.Equal(t, 1, fw.writes)

			rec := serveBeaconResponse(t, resp)
			require.Equal(t, http.StatusOK, rec.Code)
			require.NotEmpty(t, rec.Body.Bytes())
		})
	}
}

func TestHeadValidatorBalancesSlowClientDoesNotBlockHeadStatePublish(t *testing.T) {
	_, _, _, _, postState, h, _, syncedData, _, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	require.True(t, ok)

	w := newStalledStreamWriter()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v1/beacon/states/head/validator_balances", http.NoBody)
	handlerDone := make(chan struct{})
	go func() {
		defer close(handlerDone)
		h.mux.ServeHTTP(w, request)
	}()
	defer func() {
		close(w.release)
		<-handlerDone
	}()
	waitDone(t, w.started, "validator_balances handler never wrote its response")

	published := make(chan error, 1)
	go func() { published <- manager.OnHeadState(postState) }()
	select {
	case err := <-published:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled head validator_balances response blocked the head-state writer")
	}
}

func TestResponseValidatorsBalancesUsesTypedFastPathAndStreams(t *testing.T) {
	const count = 10_000
	balances := solid.NewUint64ListSSZ(count)
	for i := range count {
		balances.Append(32_000_000_000 + uint64(i))
	}

	resp := responseValidatorsBalances(nil, balances, false, true)
	_, ok := resp.Data.(beaconhttp.FastJSONMarshaler)
	require.True(t, ok)

	h := beaconhttp.HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*beaconhttp.BeaconResponse, error) {
		return resp, nil
	})
	cw := &balanceCountingFailingWriter{}
	h(cw, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
	require.GreaterOrEqual(t, cw.writes, 2)

	var nilBalances *validatorBalances
	nilResp := newBeaconResponse(nilBalances).WithFinalized(false)
	recNil := serveBeaconResponse(t, nilResp)
	require.Equal(t, http.StatusOK, recNil.Code)
	require.Equal(t, `{"data":null,"execution_optimistic":false,"finalized":false}`+"\n", recNil.Body.String())

	marshaledNil, err := json.Marshal(nilBalances)
	require.NoError(t, err)
	require.Equal(t, "null", string(marshaledNil))
}

func TestReadOptionalValidatorIDsBlankBody(t *testing.T) {
	for _, tc := range []struct {
		body    string
		wantErr bool
	}{
		{"", false},
		{" \t\r\n", false},
		{"\f", true},
		{"\v", true},
		{"\u00a0", true},
	} {
		t.Run(fmt.Sprintf("%q", tc.body), func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			ids, err := readOptionalValidatorIDs(httptest.NewRecorder(), req)
			require.Equal(t, tc.wantErr, err != nil, err)
			require.Empty(t, ids)
		})
	}
}
