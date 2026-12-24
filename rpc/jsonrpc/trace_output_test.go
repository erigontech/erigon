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
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/rpc/jsonstream"
)

func quoted(c string, n int) string { return `"` + strings.Repeat(c, n) + `"` }

// TestBlockTraceOutputKeepsOrderUnderLimit finishes the transactions in reverse order with room
// for one waiting chunk only, on a stream with a writer and on one read back from its buffer.
func TestBlockTraceOutputKeepsOrderUnderLimit(t *testing.T) {
	const txns = 5
	for _, buffered := range []bool{false, true} {
		var want strings.Builder
		var got bytes.Buffer
		stream := jsonstream.New(&got)
		if buffered {
			stream = jsonstream.New(nil)
		}
		synctest.Test(t, func(t *testing.T) {
			out := newBlockTraceOutput(txns, 1)
			var wg sync.WaitGroup
			want.WriteByte('[')
			for i := txns - 1; i >= 0; i-- {
				wg.Go(func() {
					o := out.txn(t.Context(), i)
					v := quoted(string(rune('a'+i)), 3*traceChunkSize+i)
					for len(v) > 0 {
						n := min(len(v), 100_000)
						_, err := o.Write([]byte(v[:n]))
						require.NoError(t, err)
						v = v[n:]
					}
					o.finish()
				})
				synctest.Wait()
				require.LessOrEqual(t, len(out.waiting), 1)
			}
			stream.WriteArrayStart()
			for i := range txns {
				require.True(t, out.writeTxn(t.Context(), i, stream))
				if i > 0 {
					want.WriteByte(',')
				}
				want.WriteString(quoted(string(rune('a'+i)), 3*traceChunkSize+i))
			}
			stream.WriteArrayEnd()
			want.WriteByte(']')
			wg.Wait()
			require.Empty(t, out.waiting)
			require.Empty(t, out.inTurn)
		})
		have := stream.Buffer()
		if !buffered {
			require.NoError(t, stream.Flush())
			have = got.Bytes()
		}
		require.True(t, want.String() == string(have), "buffered=%v", buffered)
	}
}

// TestBlockTraceOutputCancel checks who stops when the replay fails: a waiting transaction drops
// its output, the one in turn still ends its value.
func TestBlockTraceOutputCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := newBlockTraceOutput(2, 1)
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
		_, err = first.Write([]byte(`b"`))
		require.NoError(t, err)
		first.finish()
		wg.Wait()

		require.ErrorIs(t, waitErr, context.Canceled)
		require.False(t, out.writeTxn(ctx, 1, stream))
		stream.WriteArrayEnd()
		require.NoError(t, stream.Flush())
		require.Equal(t, `["ab"]`, got.String())
	})
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("client is gone") }

func TestBlockTraceOutputStopsWhenClientIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := newBlockTraceOutput(1, 1)
		first := out.txn(t.Context(), 0)
		var writeErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, writeErr = first.Write(make([]byte, 20*traceChunkSize))
			first.finish()
		})
		stream := jsonstream.New(failingWriter{})
		require.True(t, out.writeTxn(t.Context(), 0, stream))
		require.Error(t, stream.Flush())
		close(out.writerGone)
		wg.Wait()
		// Free slots may let a part of the rest through first.
		if writeErr != nil {
			require.ErrorIs(t, writeErr, errTraceWriterGone)
		}
	})
}
