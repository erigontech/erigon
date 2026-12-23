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
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

type spyFastData struct {
	fastCalls    int
	marshalCalls int
	payload      string
	fastErr      error
}

func (d *spyFastData) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	d.fastCalls++
	if d.fastErr != nil {
		return d.fastErr
	}
	s.WriteRaw(d.payload)
	return s.Err()
}

func (d *spyFastData) MarshalJSON() ([]byte, error) {
	d.marshalCalls++
	return []byte(d.payload), nil
}

type valueReceiverFastData struct {
	v int
}

func (d valueReceiverFastData) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.v)
}

func (d valueReceiverFastData) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	s.Int(int64(d.v))
	return s.Err()
}

type nilSliceFastData []int

func (d nilSliceFastData) MarshalJSON() ([]byte, error) {
	return json.Marshal([]int(d))
}

func (d nilSliceFastData) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	s.WriteEmptyArray()
	return s.Err()
}

type elOnlyFastData struct {
	Value int `json:"value"`
}

func (elOnlyFastData) MarshalFastJSONTo(*jsonstream.Stream) error {
	panic("unexpected EL jsonstream.Marshaler opt-in")
}

type chunkedFastData struct {
	chunks int
	sent   int
}

func (d *chunkedFastData) MarshalJSON() ([]byte, error) {
	return nil, errors.New("unexpected fallback")
}

func (d *chunkedFastData) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	s.WriteArrayStart()
	elem := bytes.Repeat([]byte("1"), 1024)
	for range d.chunks {
		d.sent++
		s.WriteString(string(elem))
		if err := s.Err(); err != nil {
			return err
		}
	}
	s.WriteArrayEnd()
	return s.Err()
}

type trackingResponseWriter struct {
	header   http.Header
	writes   int
	maxWrite int
	failAt   int
	buf      bytes.Buffer
}

func (w *trackingResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *trackingResponseWriter) WriteHeader(int) {}

func (w *trackingResponseWriter) Write(p []byte) (int, error) {
	w.writes++
	if len(p) > w.maxWrite {
		w.maxWrite = len(p)
	}
	if w.failAt > 0 && w.writes >= w.failAt {
		return 0, io.ErrClosedPipe
	}
	return w.buf.Write(p)
}

func TestHandleEndpointFastJSONDispatchAndMetadataParity(t *testing.T) {
	for _, tc := range []struct {
		name       string
		optimistic *bool
		finalized  *bool
		version    *clparams.StateVersion
	}{
		{name: "data only"},
		{name: "optimistic false", optimistic: new(false)},
		{name: "optimistic true finalized false", optimistic: new(true), finalized: new(false)},
		{name: "optimistic false finalized true version deneb", optimistic: new(false), finalized: new(true), version: new(clparams.DenebVersion)},
		{name: "version only", version: new(clparams.ElectraVersion)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := &spyFastData{payload: `[{"index":"0","balance":"1"}]`}
			resp := NewBeaconResponse(data)
			resp.ExecutionOptimistic = tc.optimistic
			resp.Finalized = tc.finalized
			resp.Version = tc.version

			wantBytes, err := json.Marshal(resp)
			require.NoError(t, err)
			require.Equal(t, 1, data.marshalCalls)
			require.Equal(t, 0, data.fastCalls)

			data.marshalCalls = 0
			h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
				return resp, nil
			})
			rec := httptest.NewRecorder()
			h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			require.Equal(t, 1, data.fastCalls)
			require.Equal(t, 0, data.marshalCalls)
			require.Equal(t, string(wantBytes)+"\n", rec.Body.String())
		})
	}
}

func TestHandleEndpointFastJSONFallbackOnExtra(t *testing.T) {
	data := &spyFastData{payload: `[]`}
	resp := NewBeaconResponse(data).WithFinalized(true).With("custom", "meta")

	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return resp, nil
	})
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, 0, data.fastCalls)
	require.Equal(t, 1, data.marshalCalls)
	require.Equal(t, `{"custom":"meta","data":[],"execution_optimistic":false,"finalized":true}`+"\n", rec.Body.String())
}

type streamOnlyData int

func (d streamOnlyData) MarshalBeaconJSONTo(s *jsonstream.Stream) error {
	s.WriteEmptyArray()
	return s.Err()
}

func TestHandleEndpointFastJSONNoUnintendedOptInAndTypedNil(t *testing.T) {
	t.Run("streaming requires a JSON fallback", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, encodeJSONResponse(&buf, NewBeaconResponse(streamOnlyData(7))))
		require.Equal(t, "{\"data\":7}\n", buf.String())
	})

	t.Run("EL jsonstream.Marshaler does not opt in", func(t *testing.T) {
		var _ jsonstream.Marshaler = elOnlyFastData{}
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(elOnlyFastData{Value: 7}), nil
		})
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, `{"data":{"value":7}}`+"\n", rec.Body.String())
	})

	t.Run("typed nil pointer with value receiver does not panic", func(t *testing.T) {
		var nilVal *valueReceiverFastData
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(nilVal).WithFinalized(false), nil
		})
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, `{"data":null,"execution_optimistic":false,"finalized":false}`+"\n", rec.Body.String())
	})

	t.Run("typed nil pointer with pointer receiver writes null", func(t *testing.T) {
		var nilPtr *spyFastData
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(nilPtr), nil
		})
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, `{"data":null}`+"\n", rec.Body.String())
	})

	t.Run("typed nil slice falls back to encoding/json", func(t *testing.T) {
		var nilSlice nilSliceFastData
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(nilSlice), nil
		})
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, `{"data":null}`+"\n", rec.Body.String())
	})
}

func TestHandleEndpointFastJSONBoundedFlushAndErrorRecovery(t *testing.T) {
	t.Run("streams past flush threshold in bounded writes", func(t *testing.T) {
		data := &chunkedFastData{chunks: 400}
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(data), nil
		})
		tw := &trackingResponseWriter{}
		h(tw, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.GreaterOrEqual(t, tw.writes, 2)
		require.Less(t, tw.maxWrite, tw.buf.Len())
		require.Equal(t, 400, data.sent)
	})

	t.Run("stops early on failing writer and keeps pool clean", func(t *testing.T) {
		data := &chunkedFastData{chunks: 600}
		h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(data), nil
		})
		tw := &trackingResponseWriter{failAt: 1}
		h(tw, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, 1, tw.writes)
		require.Less(t, data.sent, 600)

		okData := &spyFastData{payload: `[]`}
		okH := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(okData), nil
		})
		rec := httptest.NewRecorder()
		okH(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, `{"data":[]}`+"\n", rec.Body.String())
	})

	t.Run("final flush fails after a successful write", func(t *testing.T) {
		data := &chunkedFastData{chunks: 400}
		tw := &trackingResponseWriter{failAt: 2}
		err := encodeJSONResponse(tw, NewBeaconResponse(data))
		require.ErrorIs(t, err, io.ErrClosedPipe)
		require.Equal(t, 2, tw.writes)
		require.GreaterOrEqual(t, tw.buf.Len(), jsonstream.FlushThreshold)
		require.Equal(t, data.chunks, data.sent)
	})

	t.Run("marshaler error does not poison pooled stream", func(t *testing.T) {
		bad := &spyFastData{fastErr: errors.New("boom")}
		badH := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(bad), nil
		})
		recBad := httptest.NewRecorder()
		badH(recBad, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Empty(t, recBad.Body.Bytes())

		good := &spyFastData{payload: `{"ok":true}`}
		goodH := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(good), nil
		})
		recGood := httptest.NewRecorder()
		goodH(recGood, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody))
		require.Equal(t, `{"data":{"ok":true}}`+"\n", recGood.Body.String())
	})
}
