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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

type timedIdentityView struct {
	synced_data.SyncedData
	elapsed time.Duration
}

func (s *timedIdentityView) ViewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	return s.SyncedData.ViewHeadStateWithIdentity(func(st *state.CachingBeaconState, root common.Hash, slot uint64) error {
		start := time.Now()
		err := fn(st, root, slot)
		s.elapsed += time.Since(start)
		return err
	})
}

func BenchmarkValidatorIdentitiesHTTP(b *testing.B) {
	const count = 32_768
	cfg := clparams.MainnetBeaconConfig
	st := state.New(&cfg)
	validators, balances := buildMixedValidatorRegistry(count, 250_000)
	st.SetValidators(validators)
	st.SetBalances(balances)
	manager := synced_data.NewSyncedDataManager(&cfg, true)
	if err := manager.OnOwnedHeadStateWithBlockRoot(st, common.Hash{1}); err != nil {
		b.Fatal(err)
	}
	view := &timedIdentityView{SyncedData: manager}
	h := &ApiHandler{
		indiciesDB:              mdbxtest.New(b, b.TempDir(), dbcfg.CaplinDB),
		syncedData:              view,
		forkchoiceStore:         &mock_services.ForkChoiceStorageMock{},
		enableMemoizedHeadState: true,
	}
	router := chi.NewRouter()
	router.Post("/eth/v1/beacon/states/{state_id}/validator_identities", beaconhttp.HandleEndpointFunc(h.PostEthV1ValidatorIdentities))
	for _, n := range []int{1, 8, 512, count / 2, 0} {
		name, body := "all", []byte("[]")
		if n > 0 {
			name = "ids=" + strconv.Itoa(n)
			var err error
			body, err = json.Marshal(makeFilterIDs(count, n))
			if err != nil {
				b.Fatal(err)
			}
		}
		b.Run(name, func(b *testing.B) {
			request := func() *http.Request {
				req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/eth/v1/beacon/states/head/validator_identities", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Accept", "application/octet-stream")
				return req
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, request())
			want := n
			if n == 0 {
				want = count
			}
			if rec.Code != http.StatusOK || rec.Body.Len() != want*(&validatorIdentityResponse{}).EncodingSizeSSZ() {
				b.Fatalf("status %d, response length %d", rec.Code, rec.Body.Len())
			}
			w := &statusResponseWriter{header: make(http.Header)}
			latency := make([]time.Duration, b.N)
			view.elapsed = 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				clear(w.header)
				w.code = 0
				req := request()
				start := time.Now()
				router.ServeHTTP(w, req)
				latency[i] = time.Since(start)
				if w.code != http.StatusOK {
					b.Fatalf("status %d", w.code)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(view.elapsed)/float64(b.N), "view-ns/op")
			if b.N >= 100 {
				slices.Sort(latency)
				b.ReportMetric(float64(latency[b.N-1-b.N/100]), "p99-ns/op")
			}
		})
	}
}
