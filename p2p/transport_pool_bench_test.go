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

package p2p

import (
	"bytes"
	"strconv"
	"testing"
)

var benchSizes = []int{512, 128 * 1024}

func BenchmarkReadMsgCopyFresh(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			data := make([]byte, n)
			b.ReportAllocs()
			for b.Loop() {
				_ = bytes.Clone(data)
			}
		})
	}
}

func BenchmarkReadMsgCopyPooled(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			data := make([]byte, n)
			b.ReportAllocs()
			for b.Loop() {
				buf := pooledCopy(data)
				msg := Msg{Data: *buf, buf: buf}
				msg.Release()
			}
		})
	}
}
