// Copyright 2024 The Erigon Authors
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

package health

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/erigontech/erigon/common/hexutil"

	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
)

type netApiStub struct {
	response hexutil.Uint
	error    error
}

func (n *netApiStub) PeerCount(_ context.Context) (hexutil.Uint, error) {
	return n.response, n.error
}

type ethApiStub struct {
	blockResult   *ethapi.RPCBlock
	blockError    error
	syncingResult any
	syncingError  error
}

func (e *ethApiStub) GetBlockByNumber(_ context.Context, _ rpc.BlockNumber, _ bool) (*ethapi.RPCBlock, error) {
	return e.blockResult, e.blockError
}

func (e *ethApiStub) Syncing(_ context.Context) (any, error) {
	return e.syncingResult, e.syncingError
}

func TestProcessHealthcheckIfNeeded_HeadersTests(t *testing.T) {
	cases := []struct {
		headers             []string
		netApiResponse      hexutil.Uint
		netApiError         error
		ethApiBlockResult   *ethapi.RPCBlock
		ethApiBlockError    error
		ethApiSyncingResult any
		ethApiSyncingError  error
		expectedStatusCode  int
		expectedBody        map[string]string
	}{
		// 0 - sync check enabled - syncing
		{
			headers:             []string{"synced"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusOK,
			expectedBody: map[string]string{
				synced:           "HEALTHY",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 1 - sync check enabled - not syncing
		{
			headers:             []string{"synced"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: struct{}{},
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "ERROR: not synced",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 2 - sync check enabled - error checking sync
		{
			headers:             []string{"synced"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: struct{}{},
			ethApiSyncingError:  errors.New("problem checking sync"),
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "ERROR: problem checking sync",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 3 - peer count enabled - good request
		{
			headers:             []string{"min_peer_count1"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusOK,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "HEALTHY",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 4 - peer count enabled - not enough peers
		{
			headers:             []string{"min_peer_count10"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "ERROR: not enough peers: 1 (minimum 10)",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 5 - peer count enabled - error checking peers
		{
			headers:             []string{"min_peer_count10"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         errors.New("problem checking peers"),
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "ERROR: problem checking peers",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 6 - peer count enabled - badly formed request
		{
			headers:             []string{"min_peer_countABC"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "ERROR: strconv.Atoi: parsing \"abc\": invalid syntax",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 7 - block check - all ok
		{
			headers:             []string{"check_block10"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   &ethapi.RPCBlock{},
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusOK,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "HEALTHY",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 8 - block check - no block found
		{
			headers:             []string{"check_block10"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "ERROR: no known block with number 10 (a hex)",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 9 - block check - error checking block
		{
			headers:             []string{"check_block10"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    errors.New("problem checking block"),
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "ERROR: problem checking block",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 10 - block check - badly formed request
		{
			headers:             []string{"check_blockABC"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "ERROR: strconv.Atoi: parsing \"abc\": invalid syntax",
				maxSecondsBehind: "DISABLED",
			},
		},
		// 11 - seconds check - all ok
		{
			headers:             []string{"max_seconds_behind60"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   &ethapi.RPCBlock{RPCHeader: ethapi.RPCHeader{Timestamp: hexutil.Uint64(time.Now().Add(-10 * time.Second).Unix())}},
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusOK,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "HEALTHY",
			},
		},
		// 12 - seconds check - too old
		{
			headers:             []string{"max_seconds_behind60"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   &ethapi.RPCBlock{RPCHeader: ethapi.RPCHeader{Timestamp: hexutil.Uint64(time.Now().Add(-1 * time.Hour).Unix())}},
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "ERROR: timestamp too old: got ts:",
			},
		},
		// 13 - seconds check - less than 0 seconds
		{
			headers:             []string{"max_seconds_behind-1"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   &ethapi.RPCBlock{RPCHeader: ethapi.RPCHeader{Timestamp: hexutil.Uint64(time.Now().Add(1 * time.Hour).Unix())}},
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "ERROR: bad header value",
			},
		},
		// 14 - seconds check - badly formed request
		{
			headers:             []string{"max_seconds_behindABC"},
			netApiResponse:      hexutil.Uint(1),
			netApiError:         nil,
			ethApiBlockResult:   nil,
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusInternalServerError,
			expectedBody: map[string]string{
				synced:           "DISABLED",
				minPeerCount:     "DISABLED",
				checkBlock:       "DISABLED",
				maxSecondsBehind: "ERROR: strconv.Atoi: parsing \"abc\": invalid syntax",
			},
		},
		// 15 - all checks - report ok
		{
			headers:             []string{"synced", "check_block10", "min_peer_count1", "max_seconds_behind60"},
			netApiResponse:      hexutil.Uint(10),
			netApiError:         nil,
			ethApiBlockResult:   &ethapi.RPCBlock{RPCHeader: ethapi.RPCHeader{Timestamp: hexutil.Uint64(time.Now().Add(1 * time.Second).Unix())}},
			ethApiBlockError:    nil,
			ethApiSyncingResult: false,
			ethApiSyncingError:  nil,
			expectedStatusCode:  http.StatusOK,
			expectedBody: map[string]string{
				synced:           "HEALTHY",
				minPeerCount:     "HEALTHY",
				checkBlock:       "HEALTHY",
				maxSecondsBehind: "HEALTHY",
			},
		},
	}

	for idx, c := range cases {
		w := httptest.NewRecorder()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://localhost:9090/health", nil)
		if err != nil {
			t.Errorf("%v: creating request: %v", idx, err)
		}

		for _, header := range c.headers {
			r.Header.Add("X-ERIGON-HEALTHCHECK", header)
		}

		netAPI := rpc.API{
			Namespace: "",
			Version:   "",
			Service: &netApiStub{
				response: c.netApiResponse,
				error:    c.netApiError,
			},
			Public: false,
		}

		ethAPI := rpc.API{
			Namespace: "",
			Version:   "",
			Service: &ethApiStub{
				blockResult:   c.ethApiBlockResult,
				blockError:    c.ethApiBlockError,
				syncingResult: c.ethApiSyncingResult,
				syncingError:  c.ethApiSyncingError,
			},
			Public: false,
		}

		apis := make([]rpc.API, 2)
		apis[0] = netAPI
		apis[1] = ethAPI

		ProcessHealthcheckIfNeeded(w, r, apis)

		result := w.Result()
		if result.StatusCode != c.expectedStatusCode {
			t.Errorf("%v: expected status code: %v, but got: %v", idx, c.expectedStatusCode, result.StatusCode)
		}

		bodyBytes, err := io.ReadAll(result.Body)
		if err != nil {
			t.Errorf("%v: reading response body: %s", idx, err)
		}

		var body map[string]string
		err = json.Unmarshal(bodyBytes, &body)
		if err != nil {
			t.Errorf("%v: unmarshalling the response body: %s", idx, err)
		}
		result.Body.Close()

		for k, v := range c.expectedBody {
			val, found := body[k]
			if !found {
				t.Errorf("%v: expected the key: %s to be in the response body but it wasn't there", idx, k)
			}
			if !strings.Contains(val, v) {
				t.Errorf("%v: expected the response body key: %s to contain: %s, but it contained: %s", idx, k, v, val)
			}
		}
	}
}

func TestProcessHealthcheckIfNeeded_RequestBody(t *testing.T) {
	cases := []struct {
		body               string
		netApiResponse     hexutil.Uint
		netApiError        error
		ethApiBlockResult  *ethapi.RPCBlock
		ethApiBlockError   error
		expectedStatusCode int
		expectedBody       map[string]string
	}{
		// 0 - happy path
		{
			body:               "{\"min_peer_count\": 1, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        nil,
			ethApiBlockResult:  &ethapi.RPCBlock{},
			ethApiBlockError:   nil,
			expectedStatusCode: http.StatusOK,
			expectedBody: map[string]string{
				"healthcheck_query": "HEALTHY",
				"min_peer_count":    "HEALTHY",
				"check_block":       "HEALTHY",
			},
		},
		// 1 - bad request body
		{
			body:               "{\"min_peer_count\" 1, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        nil,
			ethApiBlockResult:  &ethapi.RPCBlock{},
			ethApiBlockError:   nil,
			expectedStatusCode: http.StatusInternalServerError,
			expectedBody: map[string]string{
				"healthcheck_query": "ERROR:",
				"min_peer_count":    "DISABLED",
				"check_block":       "DISABLED",
			},
		},
		// 2 - min peers - error from api
		{
			body:               "{\"min_peer_count\": 1, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        errors.New("problem getting peers"),
			ethApiBlockResult:  &ethapi.RPCBlock{},
			ethApiBlockError:   nil,
			expectedStatusCode: http.StatusInternalServerError,
			expectedBody: map[string]string{
				"healthcheck_query": "HEALTHY",
				"min_peer_count":    "ERROR: problem getting peers",
				"check_block":       "HEALTHY",
			},
		},
		// 3 - min peers - not enough peers
		{
			body:               "{\"min_peer_count\": 10, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        nil,
			ethApiBlockResult:  &ethapi.RPCBlock{},
			ethApiBlockError:   nil,
			expectedStatusCode: http.StatusInternalServerError,
			expectedBody: map[string]string{
				"healthcheck_query": "HEALTHY",
				"min_peer_count":    "ERROR: not enough peers",
				"check_block":       "HEALTHY",
			},
		},
		// 4 - check block - no block
		{
			body:               "{\"min_peer_count\": 1, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        nil,
			ethApiBlockResult:  nil,
			ethApiBlockError:   nil,
			expectedStatusCode: http.StatusInternalServerError,
			expectedBody: map[string]string{
				"healthcheck_query": "HEALTHY",
				"min_peer_count":    "HEALTHY",
				"check_block":       "ERROR: no known block with number ",
			},
		},
		// 5 - check block - error getting block info
		{
			body:               "{\"min_peer_count\": 1, \"known_block\": 123}",
			netApiResponse:     hexutil.Uint(1),
			netApiError:        nil,
			ethApiBlockResult:  nil,
			ethApiBlockError:   errors.New("problem getting block"),
			expectedStatusCode: http.StatusInternalServerError,
			expectedBody: map[string]string{
				"healthcheck_query": "HEALTHY",
				"min_peer_count":    "HEALTHY",
				"check_block":       "ERROR: problem getting block",
			},
		},
	}

	for idx, c := range cases {
		w := httptest.NewRecorder()
		r, err := http.NewRequest(http.MethodGet, "http://localhost:9090/health", nil) //nolint:noctx
		if err != nil {
			t.Errorf("%v: creating request: %v", idx, err)
		}

		r.Body = io.NopCloser(strings.NewReader(c.body))

		netAPI := rpc.API{
			Namespace: "",
			Version:   "",
			Service: &netApiStub{
				response: c.netApiResponse,
				error:    c.netApiError,
			},
			Public: false,
		}

		ethAPI := rpc.API{
			Namespace: "",
			Version:   "",
			Service: &ethApiStub{
				blockResult: c.ethApiBlockResult,
				blockError:  c.ethApiBlockError,
			},
			Public: false,
		}

		apis := make([]rpc.API, 2)
		apis[0] = netAPI
		apis[1] = ethAPI

		ProcessHealthcheckIfNeeded(w, r, apis)

		result := w.Result()
		if result.StatusCode != c.expectedStatusCode {
			t.Errorf("%v: expected status code: %v, but got: %v", idx, c.expectedStatusCode, result.StatusCode)
		}

		bodyBytes, err := io.ReadAll(result.Body)
		if err != nil {
			t.Errorf("%v: reading response body: %s", idx, err)
		}

		var body map[string]string
		err = json.Unmarshal(bodyBytes, &body)
		if err != nil {
			t.Errorf("%v: unmarshalling the response body: %s", idx, err)
		}
		result.Body.Close()

		for k, v := range c.expectedBody {
			val, found := body[k]
			if !found {
				t.Errorf("%v: expected the key: %s to be in the response body but it wasn't there", idx, k)
			}
			if !strings.Contains(val, v) {
				t.Errorf("%v: expected the response body key: %s to contain: %s, but it contained: %s", idx, k, v, val)
			}
		}
	}
}

// TestProcessHealthcheckIfNeeded_BodyTooLarge pins that a body over maxBodySize is rejected
// before any check runs, even when it holds a valid query.
func TestProcessHealthcheckIfNeeded_BodyTooLarge(t *testing.T) {
	body := `{"known_block": 1}` + strings.Repeat(" ", maxBodySize)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/health", strings.NewReader(body))
	w := httptest.NewRecorder()
	apis := []rpc.API{{Service: &ethApiStub{blockResult: &ethapi.RPCBlock{}}}}

	ProcessHealthcheckIfNeeded(w, r, apis)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected status code %v, got %v", http.StatusInternalServerError, w.Code)
	}
	var got map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got["healthcheck_query"], "too large") || got["check_block"] != "DISABLED" {
		t.Fatalf("unexpected response %v", got)
	}
}

func TestProcessHealthcheckIfNeeded_HeadersWithoutEthAPI(t *testing.T) {
	apis := []rpc.API{{Namespace: "net", Service: &netApiStub{response: 1}}}
	for header, key := range map[string]string{
		"synced":                synced,
		"check_block1":          checkBlock,
		"max_seconds_behind600": maxSecondsBehind,
	} {
		t.Run(key, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
			r.Header.Set(healthHeader, header)
			w := httptest.NewRecorder()

			ProcessHealthcheckIfNeeded(w, r, apis)

			if w.Code != http.StatusInternalServerError {
				t.Fatalf("expected status code %v, got %v", http.StatusInternalServerError, w.Code)
			}
			var got map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(got[key], "`eth` namespace isn't enabled") {
				t.Fatalf("unexpected response %v", got)
			}
		})
	}
}
