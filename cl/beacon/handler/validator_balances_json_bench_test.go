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
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

type countingDiscardResponseWriter struct {
	header http.Header
	code   int
	bytes  int64
}

func (w *countingDiscardResponseWriter) Header() http.Header { return w.header }
func (w *countingDiscardResponseWriter) WriteHeader(code int) {
	w.code = code
}

func (w *countingDiscardResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.bytes += int64(len(p))
	return len(p), nil
}

func newBenchBalancesRouter(b *testing.B, count int) http.Handler {
	b.Helper()
	cfg := clparams.MainnetBeaconConfig
	st := state.New(&cfg)
	balances := solid.NewUint64ListSSZ(count)
	for i := range count {
		balances.Append(32_000_000_000 + uint64(i))
	}
	st.SetBalances(balances)

	syncedData := synced_data.NewSyncedDataManager(&cfg, true)
	if err := syncedData.OnHeadState(st); err != nil {
		b.Fatal(err)
	}
	fcu := &mock_services2.ForkChoiceStorageMock{}
	h := &ApiHandler{
		indiciesDB:      mdbxtest.New(b, b.TempDir(), dbcfg.CaplinDB),
		syncedData:      syncedData,
		forkchoiceStore: fcu,
	}
	r := chi.NewRouter()
	r.Get("/eth/v1/beacon/states/{state_id}/validator_balances", beaconhttp.HandleEndpointFunc(h.GetEthV1BeaconValidatorsBalances))
	r.Post("/eth/v1/beacon/states/{state_id}/validator_balances", beaconhttp.HandleEndpointFunc(h.PostEthV1BeaconValidatorsBalances))
	return r
}

func makeFilterIDs(registrySize, n int) []string {
	ids := make([]string, n)
	step := max(1, registrySize/n)
	for i := range n {
		ids[i] = strconv.Itoa((n - 1 - i) * step)
	}
	return ids
}

func BenchmarkValidatorBalancesHTTP(b *testing.B) {
	const (
		smallCount = 128
		largeCount = 10_000
	)
	smallRouter := newBenchBalancesRouter(b, smallCount)
	largeRouter := newBenchBalancesRouter(b, largeCount)

	filter64 := makeFilterIDs(largeCount, 64)
	getFilter64Path := "/eth/v1/beacon/states/head/validator_balances?id=" + strings.Join(filter64, ",")
	postFilter64Body := []byte(`["` + strings.Join(filter64, `","`) + `"]`)

	filter1000 := makeFilterIDs(largeCount, 1000)
	postFilter1000Body := []byte(`["` + strings.Join(filter1000, `","`) + `"]`)

	cases := []struct {
		name   string
		router http.Handler
		method string
		path   string
		body   []byte
	}{
		{
			name:   "get_128",
			router: smallRouter,
			method: http.MethodGet,
			path:   "/eth/v1/beacon/states/head/validator_balances",
		},
		{
			name:   "get_10000",
			router: largeRouter,
			method: http.MethodGet,
			path:   "/eth/v1/beacon/states/head/validator_balances",
		},
		{
			name:   "get_10000_filtered_64",
			router: largeRouter,
			method: http.MethodGet,
			path:   getFilter64Path,
		},
		{
			name:   "post_10000_filtered_64",
			router: largeRouter,
			method: http.MethodPost,
			path:   "/eth/v1/beacon/states/head/validator_balances",
			body:   postFilter64Body,
		},
		{
			name:   "post_10000_filtered_1000",
			router: largeRouter,
			method: http.MethodPost,
			path:   "/eth/v1/beacon/states/head/validator_balances",
			body:   postFilter1000Body,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			checkRec := httptest.NewRecorder()
			var checkBody *bytes.Reader
			if tc.body != nil {
				checkBody = bytes.NewReader(tc.body)
				tc.router.ServeHTTP(checkRec, httptest.NewRequestWithContext(b.Context(), tc.method, tc.path, checkBody))
			} else {
				tc.router.ServeHTTP(checkRec, httptest.NewRequestWithContext(b.Context(), tc.method, tc.path, http.NoBody))
			}
			if checkRec.Code != http.StatusOK || checkRec.Body.Len() == 0 {
				b.Fatalf("unexpected setup status=%d body=%q", checkRec.Code, checkRec.Body.String())
			}

			w := &countingDiscardResponseWriter{header: make(http.Header)}
			var bodyReader bytes.Reader
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				clear(w.header)
				w.code = 0
				var req *http.Request
				if tc.body != nil {
					bodyReader.Reset(tc.body)
					req = httptest.NewRequestWithContext(ctx, tc.method, tc.path, &bodyReader)
				} else {
					req = httptest.NewRequestWithContext(ctx, tc.method, tc.path, http.NoBody)
				}
				tc.router.ServeHTTP(w, req)
				if w.code != http.StatusOK {
					b.Fatalf("unexpected status=%d", w.code)
				}
			}
		})
	}
}
