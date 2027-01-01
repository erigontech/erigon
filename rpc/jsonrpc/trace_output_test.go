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

package jsonrpc

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/rpc/jsonstream"
)

// TestBlockTraceOutputKeepsOrderUnderLimit starts the transactions in reverse order. With room for one waiting chunk
// they wait for their turn, and with room for all chunks they also finish in reverse order. The output goes to a stream
// with a writer and to one read back from its buffer.
func TestBlockTraceOutputKeepsOrderUnderLimit(t *testing.T) {
	const txns = 5
	values := make([]string, txns)
	for i := range values {
		values[i] = `"` + strings.Repeat(string(rune('a'+i)), 3*traceChunkSize+i) + `"`
	}
	want := "[" + strings.Join(values, ",") + "]"
	for _, waiting := range []int{1, 4 * txns} {
		for _, buffered := range []bool{false, true} {
			var got bytes.Buffer
			stream := jsonstream.New(&got)
			if buffered {
				stream = jsonstream.New(nil)
			}
			synctest.Test(t, func(t *testing.T) {
				withWaitingTraceSlots(t, waiting)
				out := newBlockTraceOutput(txns)
				var finished atomic.Int32
				for i := txns - 1; i >= 0; i-- {
					go func() {
						o := out.txn(t.Context(), i)
						_, err := o.Write([]byte(values[i]))
						assert.NoError(t, err)
						o.finish()
						finished.Add(1)
					}()
					synctest.Wait()
					if waiting > 1 {
						require.EqualValues(t, txns-i, finished.Load())
					} else {
						require.Zero(t, finished.Load())
					}
				}
				stream.WriteArrayStart()
				for i := range txns {
					require.True(t, out.writeTxn(t.Context(), i, stream))
				}
				stream.WriteArrayEnd()
				require.Empty(t, waitingTraceSlots)
				require.Empty(t, out.inTurn)
			})
			have := stream.Buffer()
			if !buffered {
				require.NoError(t, stream.Flush())
				have = got.Bytes()
			}
			require.True(t, want == string(have), "waiting=%d buffered=%v", waiting, buffered)
		}
	}
}

// TestBlockTraceOutputCancel checks who stops when the replay fails: a waiting transaction drops
// its output, the one in turn still ends its value.
func TestBlockTraceOutputCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withWaitingTraceSlots(t, 1)
		out := newBlockTraceOutput(2)
		ctx, cancel := context.WithCancel(t.Context())
		var got bytes.Buffer
		stream := jsonstream.New(&got)
		stream.WriteArrayStart()
		first, second := out.txn(ctx, 0), out.txn(ctx, 1)

		var waitErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, waitErr = second.Write(make([]byte, 2*traceChunkSize))
		})
		synctest.Wait()
		wg.Go(func() { require.True(t, out.writeTxn(ctx, 0, stream)) })
		_, err := first.Write([]byte(`"a`))
		require.NoError(t, err)
		synctest.Wait()
		cancel()
		synctest.Wait()
		for range 50 {
			_, err = first.Write([]byte("b"))
			require.NoError(t, err)
		}
		_, err = first.Write([]byte(`"`))
		require.NoError(t, err)
		first.finish()
		wg.Wait()

		out.releaseUnwritten()
		require.ErrorIs(t, waitErr, context.Canceled)
		require.False(t, out.writeTxn(ctx, 1, stream))
		stream.WriteArrayEnd()
		require.NoError(t, stream.Flush())
		require.Equal(t, `["a`+strings.Repeat("b", 50)+`"]`, got.String())
	})
}

func TestBlockTraceOutputStopsWhenClientIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withWaitingTraceSlots(t, 1)
		out := newBlockTraceOutput(1)
		first := out.txn(t.Context(), 0)
		var writeErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, writeErr = first.Write(make([]byte, 20*traceChunkSize))
			first.finish()
		})
		stream := jsonstream.New(&countingWriter{failAt: 1})
		require.True(t, out.writeTxn(t.Context(), 0, stream))
		require.Error(t, stream.Flush())
		close(out.writerGone)
		wg.Wait()
		out.releaseUnwritten()
		require.ErrorIs(t, writeErr, errTraceWriterGone)
	})
}
