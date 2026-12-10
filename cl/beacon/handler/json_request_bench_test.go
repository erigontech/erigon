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
	"strings"
	"testing"
)

func BenchmarkDecodeJSONListTrailingWhitespace(b *testing.B) {
	for _, tc := range []struct{ name, body string }{
		{"newline", "[1]\n"},
		{"16KiB", "[1]" + strings.Repeat(" ", 16<<10)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reader := strings.NewReader(tc.body)
			req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/", reader)
			w := httptest.NewRecorder()
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.body)))
			for b.Loop() {
				reader.Reset(tc.body)
				if _, err := decodeJSONList[int](w, req, req.ContentLength, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
