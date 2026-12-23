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
	"encoding/binary"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

var handlerValidatorJSONBenchSink []byte

func benchRealisticHandlerRegistry(n int) (*solid.ValidatorSet, solid.Uint64ListSSZ) {
	validators := solid.NewValidatorSet(n)
	balances := solid.NewUint64ListSSZ(n)
	for i := range n {
		var pk [48]byte
		var wc [32]byte
		for j := range pk {
			pk[j] = byte(i*17 + j)
		}
		for j := range wc {
			wc[j] = byte(i*31 + j + 0x01)
		}
		binary.LittleEndian.PutUint32(pk[:4], uint32(i))
		wc[0] = 0x01
		slashed := i%97 == 0
		exitEpoch := uint64(math.MaxUint64)
		withdrawableEpoch := uint64(math.MaxUint64)
		if slashed {
			exitEpoch = uint64(200_000 + i%10_000)
			withdrawableEpoch = exitEpoch + 256
		}
		validators.Append(solid.NewValidatorFromParameters(
			pk,
			wc,
			32_000_000_000,
			slashed,
			uint64(i/4),
			uint64(i/4+4),
			exitEpoch,
			withdrawableEpoch,
		))
		balances.Append(32_000_000_000 + uint64(i))
	}
	return validators, balances
}

func BenchmarkResponseValidatorsJSON(b *testing.B) {
	const epoch = uint64(250_000)
	validators, balances := benchRealisticHandlerRegistry(128)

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
