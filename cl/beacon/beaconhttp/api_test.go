package beaconhttp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

type testSSZResponse struct{}

func (testSSZResponse) EncodeSSZ(buf []byte) ([]byte, error) {
	return append(buf, 1, 2, 3), nil
}

func (testSSZResponse) EncodingSizeSSZ() int {
	return 3
}

func TestHandleEndpoint_SetsEthConsensusVersionHeaderFromBodyVersion(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(map[string]any{"ok": true}).WithVersion(clparams.DenebVersion), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	rr := httptest.NewRecorder()
	h(rr, req)

	if got := rr.Header().Get("Eth-Consensus-Version"); got != "deneb" {
		t.Fatalf("Eth-Consensus-Version = %q, want %q", got, "deneb")
	}

	var body map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to decode response json: %v", err)
	}
	if got := body["version"]; got != "deneb" {
		t.Fatalf("body.version = %#v, want %q", got, "deneb")
	}
}

func TestHandleEndpoint_UsesSSZForPreferredWeightedAccept(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(testSSZResponse{}), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	req.Header.Set("Accept", "application/octet-stream;q=1,application/json;q=0.9")
	rr := httptest.NewRecorder()
	h(rr, req)

	if got := rr.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("Content-Type = %q, want %q", got, "application/octet-stream")
	}
	if got := rr.Body.Bytes(); !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("body = %v, want %v", got, []byte{1, 2, 3})
	}
}

func TestHandleEndpoint_ReadsEveryAcceptLine(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(testSSZResponse{}), nil
	})

	for _, tt := range []struct {
		accept      []string
		contentType string
	}{
		{[]string{"application/json;q=0.5", "application/octet-stream"}, "application/octet-stream"},
		{[]string{"", ""}, "application/json"},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		req.Header["Accept"] = tt.accept
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusOK, rr.Code, "%q", tt.accept)
		require.Equal(t, tt.contentType, rr.Header().Get("Content-Type"), "%q", tt.accept)
	}
}

func TestHandleEndpoint_UsesJSONForPreferredSSZAcceptWhenResponseDoesNotSupportSSZ(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(map[string]any{"ok": true}), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	req.Header.Set("Accept", "application/octet-stream;q=1,application/json;q=0.9")
	rr := httptest.NewRecorder()
	h(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body %s", rr.Code, http.StatusOK, rr.Body.String())
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want %q", got, "application/json")
	}

	var body map[string]map[string]bool
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to decode response json: %v", err)
	}
	if !body["data"]["ok"] {
		t.Fatalf("body = %#v, want data.ok=true", body)
	}
}

func TestHandleEndpoint_RejectsSSZOnlyAcceptWhenResponseDoesNotSupportSSZ(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(map[string]any{"ok": true}), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	req.Header.Set("Accept", "application/octet-stream")
	rr := httptest.NewRecorder()
	h(rr, req)

	if rr.Code != http.StatusNotAcceptable {
		t.Fatalf("status = %d, want %d", rr.Code, http.StatusNotAcceptable)
	}

	var body EndpointError
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to decode response json: %v", err)
	}
	if want := "content type must include application/json, got application/octet-stream"; body.Message != want {
		t.Fatalf("error = %#v, want %q", body, want)
	}
}

func TestHandleEndpoint_UsesSSZWhenExactTypeBeatsWildcard(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(testSSZResponse{}), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	req.Header.Set("Accept", "application/octet-stream, */*")
	rr := httptest.NewRecorder()
	h(rr, req)

	if got := rr.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("Content-Type = %q, want %q", got, "application/octet-stream")
	}
	if got := rr.Body.Bytes(); !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("body = %v, want %v", got, []byte{1, 2, 3})
	}
}

func TestHandleEndpoint_AddsAcceptToVary(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(testSSZResponse{}), nil
	})

	for _, tt := range []struct {
		accept string
		status int
	}{
		{"application/json", http.StatusOK},
		{"application/octet-stream", http.StatusOK},
		{"text/plain", http.StatusNotAcceptable},
	} {
		t.Run(tt.accept, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
			req.Header.Set("Accept", tt.accept)
			rr := httptest.NewRecorder()
			rr.Header().Set("Vary", "Origin")
			h(rr, req)

			require.Equal(t, tt.status, rr.Code)
			require.Equal(t, []string{"Origin", "Accept"}, rr.Result().Header.Values("Vary"))
		})
	}
}

func TestWillEncodeSSZ(t *testing.T) {
	tests := []struct {
		accept string
		want   bool
	}{
		{"", false},
		{"*/*", false},
		{"application/json", false},
		{"application/octet-stream", true},
		{"application/json, application/octet-stream", false},
		{"application/octet-stream, application/json", false},
		{"application/octet-stream;q=1,application/json;q=0.9", true},
		{"application/json;q=0.9,application/octet-stream;q=1", true},
		{"application/octet-stream;q=0.8,application/json;q=1", false},
		{"application/octet-stream;q=0,application/json;q=1", false},
		{"application/octet-stream;q=0", false},
		{"text/html", false},
		{"text/event-stream", false},
		{"application/octet-stream; q=1", true},
		{"text/html, application/octet-stream", false},
		{"application/octet-stream, */*", true},
		{"application/*", false},
		{"application/octet-stream, application/*", true},
		{"application/octet-stream;q=0.5, application/*", false},
		{"application/octet-stream, application/json;q=0", true},
		{"application/octet-stream;q=0.5, application/json;q=0, */*", true},
		{"application/json;q=0, application/*", true},
		{"application/json;q=0, application/octet-stream;q=0, */*", false},
		{"application/json;q=0.5, */*", true},
		{"application/json;q=0.1, application/*;q=0.9", true},
		{"application/json;q=0.1, application/octet-stream;q=0, */*", false},
		{"application/json, */*", false},
		{"text/html;q=0, */*", false},
		{"application/octet-stream;q=5", true},
	}
	for _, tt := range tests {
		if got := WillEncodeSSZ(tt.accept); got != tt.want {
			t.Errorf("WillEncodeSSZ(%q) = %v, want %v", tt.accept, got, tt.want)
		}
	}
}

func TestHandleEndpoint_DoesNotOverrideEthConsensusVersionHeader(t *testing.T) {
	h := HandleEndpointFunc(func(w http.ResponseWriter, r *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(map[string]any{"ok": true}).
			WithHeader("Eth-Consensus-Version", "capella").
			WithVersion(clparams.DenebVersion), nil
	})

	req := httptest.NewRequestWithContext(t.Context(), "GET", "/test", http.NoBody)
	rr := httptest.NewRecorder()
	h(rr, req)

	if got := rr.Header().Get("Eth-Consensus-Version"); got != "capella" {
		t.Fatalf("Eth-Consensus-Version = %q, want %q", got, "capella")
	}
}

type stateResponseWriter struct {
	*httptest.ResponseRecorder
	writes int
	failAt int
}

func (w *stateResponseWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failAt {
		return 0, io.ErrClosedPipe
	}
	return w.ResponseRecorder.Write(p)
}

func TestHandleEndpointStateSSZ(t *testing.T) {
	for version := clparams.Phase0Version; version <= clparams.HighestStateVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			st := state.New(&clparams.MainnetBeaconConfig)
			st.SetVersion(version)
			if version >= clparams.BellatrixVersion {
				st.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(version))
			}
			v := solid.NewValidator()
			v.SetEffectiveBalance(32_000_000_000)
			require.NoError(t, st.BeaconState.AddValidator(v, 32_000_000_000))
			want, err := st.EncodeSSZ(nil)
			require.NoError(t, err)
			h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
				return NewBeaconResponse(st).WithVersion(version), nil
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v2/debug/beacon/states/head", http.NoBody)
			req.Header.Set("Accept", "application/octet-stream")
			w := &stateResponseWriter{ResponseRecorder: httptest.NewRecorder()}
			h(w, req)
			require.Equal(t, http.StatusOK, w.Code)
			require.True(t, bytes.Equal(want, w.Body.Bytes()))
			require.Greater(t, w.writes, 1)
			require.Equal(t, strconv.Itoa(len(want)), w.Header().Get("Content-Length"))
			w = &stateResponseWriter{ResponseRecorder: httptest.NewRecorder(), failAt: 1}
			h(w, req)
			require.Equal(t, 1, w.writes)
			require.Empty(t, w.Body.Bytes())
			w = &stateResponseWriter{ResponseRecorder: httptest.NewRecorder(), failAt: 2}
			h(w, req)
			require.Equal(t, 2, w.writes)
			require.True(t, bytes.HasPrefix(want, w.Body.Bytes()))
		})
	}
}

func TestHandleEndpointStateSSZEncodingError(t *testing.T) {
	st := state.New(&clparams.MainnetBeaconConfig)
	st.SetVersion(clparams.FuluVersion)
	// A recovered nil dereference can crash Windows test binaries (golang/go#81238),
	// so the encoder fails with a software panic: the extra data has no backing array.
	header := cltypes.NewEth1Header(clparams.FuluVersion)
	header.Extra = &solid.ExtraData{}
	header.Extra.SetBytes([]byte{1})
	st.SetLatestExecutionPayloadHeader(header)
	h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
		return NewBeaconResponse(st), nil
	})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/eth/v2/debug/beacon/states/head", http.NoBody)
	req.Header.Set("Accept", "application/octet-stream")
	w := httptest.NewRecorder()
	h(w, req)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.Empty(t, w.Header().Get("Content-Length"))
	require.True(t, json.Valid(w.Body.Bytes()))
}

type testRawJSONMarshaler string

func (m testRawJSONMarshaler) MarshalJSON() ([]byte, error) {
	return []byte(m), nil
}

type testErrorMarshaler struct {
	err error
}

func (m testErrorMarshaler) MarshalJSON() ([]byte, error) {
	return nil, m.err
}

func newTestFuluState(tb testing.TB, validators int) *state.CachingBeaconState {
	tb.Helper()
	st := state.New(&clparams.MainnetBeaconConfig)
	st.SetVersion(clparams.FuluVersion)
	st.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(clparams.FuluVersion))
	for i := range validators {
		v := solid.NewValidator()
		v.SetEffectiveBalance(32_000_000_000)
		var pk [48]byte
		pk[0] = byte(i)
		pk[1] = byte(i >> 8)
		v.SetPublicKey(pk)
		require.NoError(tb, st.BeaconState.AddValidator(v, 32_000_000_000+uint64(i)))
	}
	return st
}

func TestHandleEndpoint_BeaconResponseJSONEquivalence(t *testing.T) {
	fuluState := newTestFuluState(t, 4)

	cases := []struct {
		name  string
		resp  *BeaconResponse
		check func(t *testing.T, body []byte)
	}{
		{
			name: "minimal",
			resp: NewBeaconResponse(map[string]any{"ok": true}),
		},
		{
			name: "metadata_false",
			resp: NewBeaconResponse(map[string]any{"slot": "42"}).
				WithFinalized(false).
				WithOptimistic(false).
				WithVersion(clparams.FuluVersion),
			check: func(t *testing.T, body []byte) {
				require.Equal(t, `{"data":{"slot":"42"},"execution_optimistic":false,"finalized":false,"version":"fulu"}`+"\n", string(body))
			},
		},
		{
			name: "metadata_true",
			resp: NewBeaconResponse(map[string]any{"slot": "42"}).
				WithFinalized(true).
				WithOptimistic(true).
				WithVersion(clparams.DenebVersion),
		},
		{
			name: "optimistic_unfinalized",
			resp: NewBeaconResponse(map[string]any{"slot": "42"}).
				WithFinalized(false).
				WithOptimistic(true).
				WithVersion(clparams.DenebVersion),
			check: func(t *testing.T, body []byte) {
				require.Equal(t, `{"data":{"slot":"42"},"execution_optimistic":true,"finalized":false,"version":"deneb"}`+"\n", string(body))
			},
		},
		{
			name: "nil_data",
			resp: NewBeaconResponse(nil).WithFinalized(false),
		},
		{
			name: "empty_extra",
			resp: &BeaconResponse{
				Data:  "x",
				Extra: map[string]any{},
			},
		},
		{
			name: "extra_keys",
			resp: NewBeaconResponse(map[string]any{"root": "0x1234"}).
				WithFinalized(true).
				WithVersion(clparams.FuluVersion).
				With("dependent_root", "0xabcd").
				With("execution_payload_blinded", false),
		},
		{
			name: "extra_collides_all_fields",
			resp: NewBeaconResponse("orig").
				WithFinalized(false).
				WithOptimistic(false).
				WithVersion(clparams.FuluVersion).
				With("data", "override").
				With("finalized", "custom").
				With("version", 99).
				With("execution_optimistic", "yes"),
			check: func(t *testing.T, body []byte) {
				var got map[string]any
				require.NoError(t, json.Unmarshal(body, &got))
				require.Equal(t, "override", got["data"])
				require.Equal(t, "custom", got["finalized"])
				require.Equal(t, float64(99), got["version"])
				require.Equal(t, "yes", got["execution_optimistic"])
			},
		},
		{
			name: "extra_collides_nil_fields",
			resp: NewBeaconResponse("orig").
				With("finalized", true).
				With("version", "custom").
				With("execution_optimistic", nil),
		},
		{
			name: "html_escaping",
			resp: NewBeaconResponse(map[string]any{"html": "<script>&></script>\u2028\u2029"}).
				With("<k&>", "<v>"),
			check: func(t *testing.T, body []byte) {
				s := string(body)
				require.Contains(t, s, `\u003cscript\u003e\u0026\u003e\u003c/script\u003e\u2028\u2029`)
				require.Contains(t, s, `\u003ck\u0026\u003e`)
				require.Contains(t, s, `\u003cv\u003e`)
			},
		},
		{
			name: "nested_marshaler",
			resp: NewBeaconResponse(testRawJSONMarshaler(`{ "a" : "<tag>&` + "\u2028\u2029" + `" , "n" : 1 }`)).
				WithFinalized(false).
				WithVersion(clparams.FuluVersion),
			check: func(t *testing.T, body []byte) {
				require.Contains(t, string(body), `\u003ctag\u003e\u0026\u2028\u2029`)
			},
		},
		{
			name: "nested_beacon_response",
			resp: NewBeaconResponse(NewBeaconResponse("inner").WithFinalized(true)).
				WithVersion(clparams.FuluVersion),
		},
		{
			name: "full_state_json",
			resp: NewBeaconResponse(fuluState).
				WithFinalized(false).
				WithOptimistic(false).
				WithVersion(clparams.FuluVersion),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantMarshaled, err := json.Marshal(tc.resp)
			require.NoError(t, err)
			wantDirect, err := tc.resp.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, wantMarshaled, wantDirect)

			h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
				return tc.resp, nil
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
			rr := httptest.NewRecorder()
			h(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)
			require.Equal(t, "application/json", rr.Header().Get("Content-Type"))

			if tc.resp.Version != nil {
				require.Equal(t, tc.resp.Version.String(), rr.Header().Get("Eth-Consensus-Version"))
			} else {
				require.Empty(t, rr.Header().Get("Eth-Consensus-Version"))
			}

			wantBody := append(append([]byte(nil), wantMarshaled...), '\n')
			require.Equal(t, wantBody, rr.Body.Bytes())
			require.True(t, bytes.HasSuffix(rr.Body.Bytes(), []byte{'\n'}))
			require.False(t, bytes.HasSuffix(rr.Body.Bytes(), []byte{'\n', '\n'}))

			if tc.check != nil {
				tc.check(t, rr.Body.Bytes())
			}
		})
	}
}

func TestHandleEndpoint_JSONEdgePaths(t *testing.T) {
	t.Run("nil_beacon_response", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return nil, nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		require.Empty(t, rr.Header().Get("Content-Type"))
		require.Empty(t, rr.Body.Bytes())
	})

	t.Run("non_beacon_response_struct", func(t *testing.T) {
		type plain struct {
			Value string `json:"value"`
		}
		val := plain{Value: "<ok>&"}
		want, err := json.Marshal(val)
		require.NoError(t, err)

		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (plain, error) {
			return val, nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
		require.Equal(t, append(want, '\n'), rr.Body.Bytes())
	})

	t.Run("beacon_response_value", func(t *testing.T) {
		val := BeaconResponse{Data: "raw"}
		want, err := json.Marshal(val)
		require.NoError(t, err)

		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (BeaconResponse, error) {
			return val, nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
		require.Equal(t, append(want, '\n'), rr.Body.Bytes())
	})

	t.Run("encode_error_marshaler", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(testErrorMarshaler{err: errors.New("marshal boom")}).
				WithVersion(clparams.FuluVersion), nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
		require.Equal(t, "fulu", rr.Header().Get("Eth-Consensus-Version"))
		require.Empty(t, rr.Body.Bytes())
	})

	t.Run("encode_error_nan", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(math.NaN()), nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
		require.Empty(t, rr.Body.Bytes())
	})

	t.Run("no_content", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewNoContentResponse().WithHeader("X-Test", "1"), nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusNoContent, rr.Code)
		require.Equal(t, "1", rr.Header().Get("X-Test"))
		require.Empty(t, rr.Header().Get("Content-Type"))
		require.Empty(t, rr.Body.Bytes())
	})

	t.Run("accepted", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewAcceptedResponse().WithHeader("X-Test", "2"), nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusAccepted, rr.Code)
		require.Equal(t, "2", rr.Header().Get("X-Test"))
		require.Empty(t, rr.Header().Get("Content-Type"))
		require.Empty(t, rr.Body.Bytes())
	})

	t.Run("custom_headers_preserved", func(t *testing.T) {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse("ok").
				WithHeaders(map[string]string{"X-A": "1"}).
				WithHeader("X-B", "2").
				WithVersion(clparams.FuluVersion), nil
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
		rr := httptest.NewRecorder()
		h(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		require.Equal(t, "1", rr.Header().Get("X-A"))
		require.Equal(t, "2", rr.Header().Get("X-B"))
		require.Equal(t, "fulu", rr.Header().Get("Eth-Consensus-Version"))
		require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
		require.Equal(t, "{\"data\":\"ok\",\"version\":\"fulu\"}\n", rr.Body.String())
	})

	t.Run("unsupported_accept", func(t *testing.T) {
		for types, data := range map[string]any{
			"application/json": "ok",
			"application/json or application/octet-stream": testSSZResponse{},
		} {
			h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
				return NewBeaconResponse(data), nil
			})
			for _, accept := range []string{"text/plain", "text/event-stream", "application/*;q=0, */*"} {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
				req.Header.Set("Accept", accept)
				rr := httptest.NewRecorder()
				h(rr, req)

				require.Equal(t, http.StatusNotAcceptable, rr.Code, accept)
				require.Contains(t, rr.Body.String(), "content type must include "+types+", got "+accept)
			}
		}
	})
}
