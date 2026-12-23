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

package beaconhttp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
)

type discardResponseWriter struct {
	header http.Header
	status int
	bytes  int
}

func (w *discardResponseWriter) Header() http.Header {
	return w.header
}

func (w *discardResponseWriter) WriteHeader(code int) {
	w.status = code
}

func (w *discardResponseWriter) Write(p []byte) (int, error) {
	w.bytes += len(p)
	return len(p), nil
}

type benchSmallHeaderData struct {
	Root      string `json:"root"`
	Canonical bool   `json:"canonical"`
	Slot      string `json:"slot"`
	Proposer  string `json:"proposer_index"`
	Parent    string `json:"parent_root"`
	StateRoot string `json:"state_root"`
}

type benchNestedMarshaler struct {
	raw []byte
}

func (m benchNestedMarshaler) MarshalJSON() ([]byte, error) {
	return m.raw, nil
}

func BenchmarkHandleEndpointJSON(b *testing.B) {
	smallResp := NewBeaconResponse(benchSmallHeaderData{
		Root:      "0xee543ec63b0e46274346e7873507fe6ba0da5a9651d8e28d88d690ed826b9d15",
		Canonical: true,
		Slot:      "430",
		Proposer:  "42",
		Parent:    "0x42800789399d95d700f6f9372b056fdaa3436ff2955cf569135883ca6b558be9",
		StateRoot: "0x47d0169c3a7a7356233e30841f4a6d95e02f179f0cf1c4078ed2811cb2ac664d",
	}).WithFinalized(true).WithOptimistic(false).WithVersion(clparams.FuluVersion)

	smallExtraResp := NewBeaconResponse(benchSmallHeaderData{
		Root:      "0xee543ec63b0e46274346e7873507fe6ba0da5a9651d8e28d88d690ed826b9d15",
		Canonical: true,
		Slot:      "430",
		Proposer:  "42",
		Parent:    "0x42800789399d95d700f6f9372b056fdaa3436ff2955cf569135883ca6b558be9",
		StateRoot: "0x47d0169c3a7a7356233e30841f4a6d95e02f179f0cf1c4078ed2811cb2ac664d",
	}).WithFinalized(true).WithOptimistic(false).WithVersion(clparams.FuluVersion).
		With("dependent_root", "0x388373a4e73b6162649e55173488a2c7fed169d52872772b17ce34a4061c8042")

	fuluState := newTestFuluState(b, 128)
	fullStateResp := NewBeaconResponse(fuluState).
		WithHeader("Eth-Consensus-Version", fuluState.Version().String()).
		WithFinalized(false).
		WithOptimistic(false).
		WithVersion(clparams.FuluVersion)

	nestedItems := make([]benchSmallHeaderData, 256)
	for i := range nestedItems {
		nestedItems[i] = benchSmallHeaderData{
			Root:      "0xee543ec63b0e46274346e7873507fe6ba0da5a9651d8e28d88d690ed826b9d15",
			Canonical: i%2 == 0,
			Slot:      "430",
			Proposer:  "42",
			Parent:    "0x42800789399d95d700f6f9372b056fdaa3436ff2955cf569135883ca6b558be9",
			StateRoot: "0x47d0169c3a7a7356233e30841f4a6d95e02f179f0cf1c4078ed2811cb2ac664d",
		}
	}
	nestedRaw, err := json.Marshal(nestedItems)
	if err != nil {
		b.Fatal(err)
	}
	nestedResp := NewBeaconResponse(benchNestedMarshaler{raw: nestedRaw}).
		WithFinalized(false).
		WithOptimistic(false).
		WithVersion(clparams.FuluVersion)

	cases := []struct {
		name string
		resp *BeaconResponse
	}{
		{name: "small", resp: smallResp},
		{name: "small_extra", resp: smallExtraResp},
		{name: "full_state", resp: fullStateResp},
		{name: "nested_marshaler", resp: nestedResp},
	}

	req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/eth/v2/debug/beacon/states/head", http.NoBody)
	req.Header.Set("Accept", "application/json")

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
				return tc.resp, nil
			})
			w := &discardResponseWriter{header: make(http.Header, 4)}
			h(w, req)
			if w.bytes == 0 {
				b.Fatal("expected non-empty response body")
			}
			b.SetBytes(int64(w.bytes))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				clear(w.header)
				w.bytes = 0
				h(w, req)
			}
		})
	}
}
