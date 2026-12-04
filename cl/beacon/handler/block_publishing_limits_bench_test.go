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
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func BenchmarkReadBoundedBody(b *testing.B) {
	for _, bc := range []struct {
		name          string
		size          int
		contentLength int64
	}{
		{"chunked_1KiB", 1 << 10, -1},
		{"known_8MiB", 8 << 20, 8 << 20},
		{"chunked_over_limit", 65 << 20, -1},
	} {
		body := make([]byte, bc.size)
		b.Run(bc.name, func(b *testing.B) {
			req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/eth/v2/beacon/blocks", nil)
			b.ReportAllocs()
			for b.Loop() {
				req.Body = io.NopCloser(bytes.NewReader(body))
				req.ContentLength = bc.contentLength
				_, _ = readBoundedBody(req, 64<<20)
			}
		})
	}
}
