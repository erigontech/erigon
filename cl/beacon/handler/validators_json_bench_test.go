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
)

var handlerValidatorJSONBenchSink []byte

func BenchmarkResponseValidatorsJSON(b *testing.B) {
	const epoch = uint64(250_000)
	validators, balances := buildMixedValidatorRegistry(128, epoch)

	b.Run("streaming_128", func(b *testing.B) {
		rec := httptest.NewRecorder()
		responseValidators(rec, nil, nil, epoch, balances, validators, false, false)
		b.SetBytes(int64(rec.Body.Len()))
		w := discardResponseWriter{header: http.Header{}}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			responseValidators(w, nil, nil, epoch, balances, validators, false, false)
		}
	})

	b.Run("single", func(b *testing.B) {
		sampleResp, err := responseValidator(42, epoch, balances, validators, false, false)
		if err != nil {
			b.Fatal(err)
		}
		sample, err := json.Marshal(sampleResp)
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(sample)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			resp, err := responseValidator(42, epoch, balances, validators, false, false)
			if err != nil {
				b.Fatal(err)
			}
			out, err := json.Marshal(resp)
			if err != nil {
				b.Fatal(err)
			}
			handlerValidatorJSONBenchSink = out
		}
	})
}
