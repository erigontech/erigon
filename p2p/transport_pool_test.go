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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMsgReleaseRecyclesPooledBuffer(t *testing.T) {
	data := make([]byte, 512)
	// sync.Pool may drop a Put (it does so on purpose under the race detector),
	// so one of several released buffers must come back.
	for range 20 {
		buf := pooledCopy(data)
		msg := Msg{Data: *buf, buf: buf}
		msg.Release()
		require.Nil(t, msg.Data, "Release clears Data")
		msg.Release() // idempotent
		if got := readMsgPool.Get().(*[]byte); got == buf {
			return
		}
	}
	t.Fatal("a released buffer is never reused")
}

func TestMsgReleaseDropsOversizedBuffer(t *testing.T) {
	buf := pooledCopy(make([]byte, maxPooledMsgCap+1))
	msg := Msg{Data: *buf, buf: buf}
	msg.Release()
	require.NotSame(t, buf, readMsgPool.Get().(*[]byte))
}

func TestMsgReleaseNonPooledIsNoop(t *testing.T) {
	msg := Msg{Data: []byte{1, 2, 3}}
	msg.Release()
	require.Equal(t, []byte{1, 2, 3}, msg.Data, "non-pooled Data is untouched by Release")
}

func TestReadMsgCopyPooledIsZeroAlloc(t *testing.T) {
	data := make([]byte, 512)
	allocs := testing.AllocsPerRun(1000, func() {
		buf := pooledCopy(data)
		msg := Msg{Data: *buf, buf: buf}
		msg.Release()
	})
	require.Zero(t, allocs, "the steady inbound copy path must not allocate")
}

func TestSmallMsgDoesNotPinLargeBuffer(t *testing.T) {
	big := pooledCopy(make([]byte, 8<<20))
	msg := Msg{Data: *big, buf: big}
	msg.Release()
	small := pooledCopy(make([]byte, 512))
	require.Less(t, cap(*small), 1<<20, "a 512-byte message holds a %d-byte buffer", cap(*small))
}
