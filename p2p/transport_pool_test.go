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
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMsgReleaseRecyclesPooledBuffer(t *testing.T) {
	// An inbound (pooled) message's buffer returns to the pool on Release and is
	// reused by the next Get; a second Release is a no-op (Data is cleared).
	buf := readMsgPool.Get(512)
	msg := Msg{Size: 512, Data: buf, pooled: true}
	msg.Release()
	require.Nil(t, msg.Data, "Release clears Data")
	msg.Release() // idempotent
	reused := readMsgPool.Get(512)
	require.Equal(t, &buf[:1][0], &reused[:1][0], "released buffer is reused by the next Get")
}

func TestMsgReleaseNonPooledIsNoop(t *testing.T) {
	// An outbound message (pooled=false) must never be returned to the pool.
	data := []byte{1, 2, 3}
	msg := Msg{Size: 3, Data: data}
	msg.Release()
	require.Equal(t, []byte{1, 2, 3}, msg.Data, "non-pooled Data is untouched by Release")
}

func TestReadMsgCopyPooledIsZeroAlloc(t *testing.T) {
	data := make([]byte, 512)
	readMsgPool.Put(readMsgPool.Get(512)) // warm the floor
	allocs := testing.AllocsPerRun(10000, func() {
		buf := readMsgPool.Get(len(data))
		copy(buf, data)
		msg := Msg{Size: uint32(len(data)), Data: buf, pooled: true}
		sink := msg.Data
		runtime.KeepAlive(sink)
		msg.Release()
	})
	require.Zero(t, allocs, "the steady inbound copy path must not allocate")
}

var benchSizes = []int{512, 128 * 1024}

func BenchmarkReadMsgCopyFresh(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(sizeName(n), func(b *testing.B) {
			data := make([]byte, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				buf := bytes.Clone(data)
				runtime.KeepAlive(buf)
			}
		})
	}
}

func BenchmarkReadMsgCopyPooled(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(sizeName(n), func(b *testing.B) {
			data := make([]byte, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				buf := readMsgPool.Get(len(data))
				copy(buf, data)
				msg := Msg{Size: uint32(len(data)), Data: buf, pooled: true}
				runtime.KeepAlive(msg.Data)
				msg.Release()
			}
		})
	}
}

func sizeName(n int) string {
	if n >= 1024 {
		return strconv.Itoa(n/1024) + "KB"
	}
	return strconv.Itoa(n) + "B"
}
