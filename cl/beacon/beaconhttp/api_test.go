package beaconhttp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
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
		body        []byte
	}{
		{[]string{"application/json;q=0.5", "application/octet-stream"}, "application/octet-stream", []byte{1, 2, 3}},
		{[]string{"application/octet-stream", "application/json;q=0"}, "application/octet-stream", []byte{1, 2, 3}},
		{[]string{"application/octet-stream;q=0.8", "application/json;q=0, */*"}, "application/octet-stream", []byte{1, 2, 3}},
		{[]string{"", ""}, "application/json", []byte("{\"data\":{}}\n")},
	} {
		t.Run(strings.Join(tt.accept, ","), func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
			req.Header["Accept"] = tt.accept
			rr := httptest.NewRecorder()
			h(rr, req)

			require.Equal(t, http.StatusOK, rr.Code, "Content-Type %q, body %q", rr.Header().Get("Content-Type"), rr.Body.String())
			require.Equal(t, tt.contentType, rr.Header().Get("Content-Type"), "body %q", rr.Body.String())
			require.Equal(t, tt.body, rr.Body.Bytes())
		})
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

	require.Equal(t, http.StatusNotAcceptable, rr.Code)
	require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
	require.JSONEq(t, `{"code":406,"message":"content type must include application/json, got application/octet-stream"}`, rr.Body.String())
}

func TestHandleEndpoint_RejectsUnsupportedAccept(t *testing.T) {
	for types, data := range map[string]any{
		"application/json": "ok",
		"application/json or application/octet-stream": testSSZResponse{},
	} {
		h := HandleEndpointFunc(func(http.ResponseWriter, *http.Request) (*BeaconResponse, error) {
			return NewBeaconResponse(data), nil
		})
		for _, accept := range [][]string{
			{"text/plain", "text/event-stream"},
			{"text/plain"},
			{"text/event-stream"},
			{"application/*;q=0, */*"},
		} {
			header := strings.Join(accept, ",")
			t.Run(types+"/"+header, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/test", http.NoBody)
				req.Header["Accept"] = accept
				rr := httptest.NewRecorder()
				h(rr, req)

				require.Equal(t, http.StatusNotAcceptable, rr.Code, "Content-Type %q, body %q", rr.Header().Get("Content-Type"), rr.Body.String())
				require.Equal(t, "application/json", rr.Header().Get("Content-Type"))
				require.JSONEq(t, `{"code":406,"message":"content type must include `+types+`, got `+header+`"}`, rr.Body.String())
			})
		}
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
