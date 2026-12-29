// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/longop"

	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func confirmStatusCode(t *testing.T, got, want int) {
	t.Helper()
	if got == want {
		return
	}
	if gotName := http.StatusText(got); len(gotName) > 0 {
		if wantName := http.StatusText(want); len(wantName) > 0 {
			t.Fatalf("response status code: got %d (%s), want %d (%s)", got, gotName, want, wantName)
		}
	}
	t.Fatalf("response status code: got %d, want %d", got, want)
}

func confirmRequestValidationCode(t *testing.T, method, contentType string, contentLength int64, expectedStatusCode int) {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, "http://url.com", nil)
	request.ContentLength = contentLength
	if len(contentType) > 0 {
		request.Header.Set("Content-Type", contentType)
	}
	code, err := validateRequest(request, MaxRequestContentLength)
	if code == 0 {
		if err != nil {
			t.Errorf("validation: got error %v, expected nil", err)
		}
	} else if err == nil {
		t.Errorf("validation: code %d: got nil, expected error", code)
	}
	confirmStatusCode(t, code, expectedStatusCode)
}

func TestHTTPErrorResponseWithDelete(t *testing.T) {
	confirmRequestValidationCode(t, http.MethodDelete, contentType, 0, http.StatusMethodNotAllowed)
}

func TestHTTPErrorResponseWithPut(t *testing.T) {
	confirmRequestValidationCode(t, http.MethodPut, contentType, 0, http.StatusMethodNotAllowed)
}

func TestHTTPErrorResponseWithMaxContentLength(t *testing.T) {
	confirmRequestValidationCode(t, http.MethodPost, contentType, MaxRequestContentLength+1, http.StatusRequestEntityTooLarge)
}

func TestHTTPErrorResponseWithEmptyContentType(t *testing.T) {
	confirmRequestValidationCode(t, http.MethodPost, "", 0, http.StatusUnsupportedMediaType)
}

func TestHTTPErrorResponseWithValidRequest(t *testing.T) {
	confirmRequestValidationCode(t, http.MethodPost, contentType, 0, 0)
}

func confirmHTTPRequestYieldsStatusCode(t *testing.T, method, contentType, body string, expectedStatusCode int) {
	t.Helper()
	s := Server{}
	ts := httptest.NewServer(&s)
	defer ts.Close()

	request, err := http.NewRequestWithContext(t.Context(), method, ts.URL, strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create a valid HTTP request: %v", err)
	}
	if len(contentType) > 0 {
		request.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	confirmStatusCode(t, resp.StatusCode, expectedStatusCode)
}

func TestHTTPResponseWithEmptyGet(t *testing.T) {
	confirmHTTPRequestYieldsStatusCode(t, http.MethodGet, "", "", http.StatusOK)
}

func TestHTTPGetQueryRequiresJSONContentType(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	for _, tc := range []struct {
		name        string
		contentType string
		wantStatus  int
	}{
		{"none", "", http.StatusUnsupportedMediaType},
		{"textPlain", "text/plain", http.StatusUnsupportedMediaType},
		{"json", contentType, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/?method=test_rets", nil)
			require.NoError(t, err)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			resp, err := ts.Client().Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, tc.wantStatus, resp.StatusCode, string(body))
			if tc.wantStatus == http.StatusOK {
				require.Contains(t, string(body), `"result":""`)
			}
		})
	}
}

// This checks that the body limit is not applied to the response of a request.
func TestHTTPRespBodyUnlimited(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	logger := log.New()
	const limit = 1 << 20
	const respLength = limit + 1

	s := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, true, logger, 100)
	defer s.Stop()
	s.SetBodyLimit(limit)
	if err := s.RegisterName("test", largeRespService{respLength}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s)
	defer ts.Close()

	c, err := DialHTTP(ts.URL, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var r string
	if err := c.Call(&r, "test_largeResp"); err != nil {
		t.Fatal(err)
	}
	if len(r) != respLength {
		t.Fatalf("response has wrong length %d, want %d", len(r), respLength)
	}
}

// TestHTTPBatchPreservesOrderWithStreaming checks that a batch mixing streamed (test_streamEcho)
// and non-streaming (test_echo) calls returns responses in request order — each answer at its index.
func TestHTTPBatchPreservesOrderWithStreaming(t *testing.T) {
	logger := log.New()
	srv := newTestServer(logger)
	defer srv.Stop()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	body := `[` +
		`{"jsonrpc":"2.0","id":1,"method":"test_streamEcho","params":["one"]},` +
		`{"jsonrpc":"2.0","id":2,"method":"test_echo","params":["two",2,{"S":"x"}]},` +
		`{"jsonrpc":"2.0","id":3,"method":"test_streamEcho","params":["three"]},` +
		`{"jsonrpc":"2.0","id":4,"method":"test_echo","params":["four",4,{"S":"y"}]}` +
		`]`

	req, err := http.NewRequestWithContext(t.Context(), "POST", ts.URL, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var arr []json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &arr))
	require.Len(t, arr, 4)

	want := []struct {
		id     int
		result string
	}{
		{1, `"one"`},
		{2, `{"String":"two","Int":2,"Args":{"S":"x"}}`},
		{3, `"three"`},
		{4, `{"String":"four","Int":4,"Args":{"S":"y"}}`},
	}
	for i, w := range want {
		var m struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		require.NoError(t, json.Unmarshal(arr[i], &m))
		require.Equal(t, w.id, m.ID, "response at index %d is out of order", i)
		require.JSONEq(t, w.result, string(m.Result), "wrong result at index %d", i)
	}
}

func TestHTTPPeerInfo(t *testing.T) {
	logger := log.New()
	s := newTestServer(logger)
	defer s.Stop()
	ts := httptest.NewServer(s)
	defer ts.Close()

	c, err := Dial(ts.URL, logger)
	if err != nil {
		t.Fatal(err)
	}
	c.SetHeader("user-agent", "ua-testing")
	c.SetHeader("origin", "origin.example.com")

	// Request peer information.
	var info PeerInfo
	if err := c.Call(&info, "test_peerInfo"); err != nil {
		t.Fatal(err)
	}

	if info.RemoteAddr == "" {
		t.Error("RemoteAddr not set")
	}
	if info.Transport != "http" {
		t.Errorf("wrong Transport %q", info.Transport)
	}
	if info.HTTP.Version != "HTTP/1.1" {
		t.Errorf("wrong HTTP.Version %q", info.HTTP.Version)
	}
	if info.HTTP.UserAgent != "ua-testing" {
		t.Errorf("wrong HTTP.UserAgent %q", info.HTTP.UserAgent)
	}
	if info.HTTP.Origin != "origin.example.com" {
		t.Errorf("wrong HTTP.Origin %q", info.HTTP.UserAgent)
	}
}

func signJwt(t *testing.T, secret []byte) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iat": time.Now().Unix()})
	signed, err := token.SignedString(secret)
	require.NoError(t, err)
	return signed
}

// Auth-scheme names are case-insensitive (RFC 7235 §2.1).
func TestCheckJwtSecretAuthScheme(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	token := signJwt(t, secret)

	cases := []struct {
		name   string
		header string
		want   bool
	}{
		{"canonical scheme", "Bearer " + token, true},
		{"lowercase scheme", "bearer " + token, true},
		{"uppercase scheme", "BEARER " + token, true},
		{"mixed case scheme", "BeArEr " + token, true},
		{"empty header", "", false},
		{"scheme without token", "Bearer ", false},
		{"header shorter than scheme", "Bear", false},
		{"other scheme", "Basic " + token, false},
		{"foreign secret", "Bearer " + signJwt(t, []byte("fedcba9876543210fedcba9876543210")), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://url.com", nil)
			r.Header.Set("Authorization", tc.header)
			require.Equal(t, tc.want, CheckJwtSecret(httptest.NewRecorder(), r, secret))
		})
	}
}

// overloadService stands in for a method whose DB gate rejected the request,
// once per callback shape: a plain method answers through writeTo, a streamable
// one writes its own envelope before the rejection happens.
type overloadService struct{}

func (*overloadService) Reject(context.Context) (string, error) { return "", kv.ErrReadTxLimitExceeded }

func (*overloadService) RejectStreaming(_ context.Context, _ *jsonstream.Stream) error {
	return kv.ErrReadTxLimitExceeded
}

// TestOverloadedRequestGets503 pins that a single request rejected by the DB gate
// answers 503, not 200, on the streaming path. The JSON-RPC error body is written
// before ServeHTTP can set the status, so anything that puts those bytes on the
// wire early makes net/http commit 200 and discard the real status. Batch requests
// and disabled streaming answer 200 through plumbing this test does not reach.
func TestOverloadedRequestGets503(t *testing.T) {
	for _, method := range []string{"test_reject", "test_rejectStreaming"} {
		t.Run(method, func(t *testing.T) {
			srv := NewServer(50, false, false, false /* disableStreaming */, log.Root(), 100)
			defer srv.Stop()
			require.NoError(t, srv.RegisterName("test", new(overloadService)))

			body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[]}`
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			require.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
			require.Contains(t, rec.Body.String(), ErrMsgServerOverloaded)
		})
	}
}

type batchOverloadService struct{ both sync.WaitGroup }

func (s *batchOverloadService) Reject(context.Context) (string, error) {
	s.both.Done()
	s.both.Wait()
	return "", kv.ErrReadTxLimitExceeded
}

func TestParallelBatchOverloadFlag(t *testing.T) {
	srv := NewServer(50, false, false, false, log.Root(), 100)
	defer srv.Stop()
	svc := &batchOverloadService{}
	svc.both.Add(2)
	require.NoError(t, srv.RegisterName("test", svc))

	body := `[{"jsonrpc":"2.0","id":1,"method":"test_reject","params":[]},` +
		`{"jsonrpc":"2.0","id":2,"method":"test_reject","params":[]}]`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	require.Equal(t, 2, strings.Count(rec.Body.String(), ErrMsgServerOverloaded), "body: %s", rec.Body.String())
}

func TestOverloadedBatchSetsNoStatusAfterBody(t *testing.T) {
	srv := NewServer(50, false, false, false, log.Root(), 100)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("test", new(overloadService)))

	body := `[{"jsonrpc":"2.0","id":1,"method":"test_reject","params":[]}]`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), ErrMsgServerOverloaded)
	require.Empty(t, rec.Header().Get("Retry-After"))
}

func TestOverloadedNotificationGets503(t *testing.T) {
	for _, body := range []string{
		`{"jsonrpc":"2.0","method":"test_reject","params":[]}`,
		`[{"jsonrpc":"2.0","method":"test_reject","params":[]}]`,
	} {
		srv := NewServer(50, false, false, false, log.Root(), 100)
		require.NoError(t, srv.RegisterName("test", new(overloadService)))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		srv.Stop()

		require.Equal(t, http.StatusServiceUnavailable, rec.Code, body)
		require.Equal(t, "1", rec.Header().Get("Retry-After"), body)
	}
}

// hangUpWriter accepts headers, then fails every body write, standing in for a
// client that goes away mid-response.
type hangUpWriter struct {
	header http.Header
	status int
}

func (w *hangUpWriter) Header() http.Header { return w.header }
func (w *hangUpWriter) WriteHeader(s int)   { w.status = s }
func (w *hangUpWriter) Write([]byte) (int, error) {
	return 0, errors.New("connection reset by peer")
}

// TestUndeliveredResponseIsCounted pins that a reply the client never received
// is recorded. The status is already sent by then, so the counter is the only
// place a truncated reply can show up.
func TestUndeliveredResponseIsCounted(t *testing.T) {
	srv := NewServer(50, false, false, false /* disableStreaming */, log.Root(), 100)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("test", new(testService)))

	before := undeliveredGauge.GetValueUint64()

	body := `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",1]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	srv.ServeHTTP(&hangUpWriter{header: make(http.Header)}, req)

	require.Greater(t, undeliveredGauge.GetValueUint64(), before,
		"a response the client never received was not recorded")
}

func TestNewContextWithHeaders(t *testing.T) {
	t.Parallel()

	expectedHeaders := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		for i := 0; i < expectedHeaders; i++ {
			key, want := fmt.Sprintf("key-%d", i), fmt.Sprintf("val-%d", i)
			if have := request.Header.Get(key); have != want {
				t.Errorf("wrong request headers for %s, want: %s, have: %s", key, want, have)
			}
		}
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{}`))
	}))
	defer server.Close()

	client, err := Dial(server.URL, log.New())
	if err != nil {
		t.Fatalf("failed to dial: %s", err)
	}
	defer client.Close()

	newHdr := func(k, v string) http.Header {
		header := http.Header{}
		header.Set(k, v)
		return header
	}
	ctx1 := NewContextWithHeaders(context.Background(), newHdr("key-0", "val-0"))
	ctx2 := NewContextWithHeaders(ctx1, newHdr("key-1", "val-1"))
	ctx3 := NewContextWithHeaders(ctx2, newHdr("key-2", "val-2"))

	expectedHeaders = 3
	if err := client.CallContext(ctx3, nil, "test"); !errors.Is(err, ErrNoResult) {
		t.Error("call failed", err)
	}

	expectedHeaders = 2
	if err := client.CallContext(ctx2, nil, "test"); !errors.Is(err, ErrNoResult) {
		t.Error("call failed:", err)
	}
}

// TestHTTPRequestFraming covers what the server answers for the shapes of body
// that reach it, including the ones that are not valid JSON.
func TestHTTPRequestFraming(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string // substring the response must contain, empty means no response
	}{
		{"call", `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",3]}`, `"result"`},
		{"call with surrounding space", "  \n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"test_echo\",\"params\":[\"x\",3]}\n ", `"result"`},
		{"batch", `[{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",3]}]`, `"result"`},
		{"empty body", ``, ``},
		{"whitespace only", "   \n\t ", ``},
		{"truncated object", `{"jsonrpc":"2.0","id":1,"method":"test_echo"`, `parse error`},
		{"not json", `hello`, `parse error`},
		// JSON whitespace is space, tab, CR and LF only. Unicode whitespace is a body.
		{"vertical tab body", "\v", `parse error`},
		{"form feed body", "\f", `parse error`},
		{"no-break space body", "\u00a0", `parse error`},
		{"unbalanced bracket", `[{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",3]}`, `parse error`},
		{"control character in string", "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"test_\x01echo\",\"params\":[]}", `parse error`},
		// A body holding more than one value is rejected. The decoder this
		// replaced stopped after the first value and ignored the rest.
		{"trailing second value", `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",3]}{"a":1}`, `parse error`},
		{"trailing garbage", `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["x",3]} oops`, `parse error`},
		// Valid JSON that is not an object reaches the handler as a zero message
		// and is an invalid request, not a parse error.
		{"bare number body", `1`, `"code":-32600`},
		{"bare string body", `"str"`, `"code":-32600`},
		{"bare bool body", `true`, `"code":-32600`},
		// Only the offending field is dropped, so the id still comes back and the
		// caller can match the error to its request.
		{"wrong-type field keeps the id", `{"jsonrpc":"2.0","id":7,"method":123,"params":["a",1]}`, `"id":7`},
	}

	srv := newTestServer(log.New())
	defer srv.Stop()

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(tc.body))
			req.Header.Set("content-type", "application/json")
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			body := rec.Body.String()
			if tc.want == "" {
				require.Empty(t, strings.TrimSpace(body), "want no response")
				return
			}
			require.Contains(t, body, tc.want)
		})
	}
}

// TestHTTPRequestFramingChunked checks a body with no content length, which is
// the case the size hint cannot help with.
func TestHTTPRequestFramingChunked(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	body := `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["` + strings.Repeat("x", 40000) + `",3]}`
	req, err := http.NewRequestWithContext(t.Context(), "POST", ts.URL, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.ContentLength = -1 // forces chunked transfer encoding
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(raw), strings.Repeat("x", 40000))
}

// TestHTTPBatchRequestFraming checks a batch whose items each carry a sizeable
// argument. Every message in a batch points into the same buffer, so this would
// catch one item's arguments bleeding into another's.
func TestHTTPBatchRequestFraming(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()

	var items []string
	for i := range 8 {
		arg := strings.Repeat(string(rune('a'+i)), 5000)
		items = append(items, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"test_echo","params":[%q,%d]}`, i+1, arg, i))
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader("["+strings.Join(items, ",")+"]"))
	req.Header.Set("content-type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	var arr []json.RawMessage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &arr))
	require.Len(t, arr, 8)
	for i := range arr {
		var m struct {
			ID     int `json:"id"`
			Result struct {
				String string `json:"String"`
				Int    int    `json:"Int"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(arr[i], &m))
		require.Equal(t, i+1, m.ID, "response %d is out of order", i)
		require.Equal(t, strings.Repeat(string(rune('a'+i)), 5000), m.Result.String, "argument %d bled", i)
		require.Equal(t, i, m.Result.Int, "argument %d bled", i)
	}
}

// TestReadAllBody checks the body reader against io.ReadAll for both a helpful
// and an unhelpful size hint.
func TestReadAllBody(t *testing.T) {
	for _, size := range []int{0, 1, 511, 512, 513, 40000} {
		want := make([]byte, size)
		for i := range want {
			want[i] = byte(i)
		}
		// an oversized hint is what a lying Content-Length produces
		for _, hint := range []int{0, size, size * 2, 1, int(smallBodyLimit)} {
			got, err := readAllBody(bytes.NewReader(want), nil, hint, untrustedUpfront, 0)
			require.NoError(t, err)
			require.Equal(t, want, got, "size %d hint %d", size, hint)
		}
	}
}

// TestHTTPLargeBodyAllocations checks that a body above smallBodyLimit with a true
// Content-Length is read without growing the buffer in many small steps.
func TestHTTPLargeBodyAllocations(t *testing.T) {
	param := strings.Repeat("a", 5*int(smallBodyLimit)+12345)
	body := `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["` + param + `"]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	codec := newHTTPServerConn(req, io.Discard, req.Body, untrustedUpfront, 0, nil)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	msgs, _, err := codec.ReadBatch(0)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(3*len(body)), "bytes allocated for a %d-byte body", len(body))
}

// serveAllocs serves body on srv and returns the bytes allocated meanwhile.
func serveAllocs(t *testing.T, srv *Server, body string) uint64 {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("content-type", "application/json")
	w := httptest.NewRecorder()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	srv.ServeHTTP(w, req)
	runtime.ReadMemStats(&after)
	require.Equal(t, http.StatusOK, w.Code)
	return after.TotalAlloc - before.TotalAlloc
}

// TestHTTPTrustedBodyAllocations checks that a server trusting Content-Length reads a large
// body into one buffer, one that does not grows it, and one that reuses its body buffer
// reads the next body of the same size without a new buffer.
func TestHTTPTrustedBodyAllocations(t *testing.T) {
	param := strings.Repeat("a", 5*int(smallBodyLimit)+12345)
	body := `{"jsonrpc":"2.0","id":1,"method":"nosuch_method","params":["` + param + `"]}`
	for _, trust := range []bool{false, true} {
		srv := NewServer(1, false, false, false, log.New(), 0)
		srv.SetTrustContentLength(trust)
		alloc := serveAllocs(t, srv, body)
		srv.Stop()
		if trust {
			require.Less(t, alloc, uint64(len(body))*3/2, "trusted")
		} else {
			require.Greater(t, alloc, uint64(len(body))*2, "untrusted")
		}
	}

	srv := NewServer(1, false, false, false, log.New(), 0)
	defer srv.Stop()
	srv.SetTrustContentLength(true)
	srv.SetReuseBodyBuffer()
	require.Greater(t, serveAllocs(t, srv, body), uint64(len(body)), "first reused")
	require.Less(t, serveAllocs(t, srv, body), uint64(len(body))/2, "second reused")
}

// The slow-log callback reads the request while the call runs, so the next request may reuse the body buffer only
// after the callback has copied what it logs.
func TestHTTPReusedBodyBufferWithSlowLog(t *testing.T) {
	srv := NewServer(1, false, false, false, log.New(), time.Millisecond)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("test", new(testService)))
	srv.SetTrustContentLength(true)
	srv.SetReuseBodyBuffer()
	for _, id := range []string{"1", "2"} {
		body := `{"jsonrpc":"2.0","id":` + id + `,"method":"test_sleep","params":[20000000]}`
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("content-type", "application/json")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	}
}

// blockingSlowLog holds every slow-log record until release is closed.
type blockingSlowLog struct{ release chan struct{} }

func (h blockingSlowLog) Log(r *log.Record) error {
	if r.Msg == "[rpc.slow] running" {
		<-h.release
	}
	return nil
}

func (blockingSlowLog) Enabled(context.Context, log.Lvl) bool { return true }

// A slow log writer must not delay the return of the call it logs.
func TestHTTPSlowLogWriterDoesNotDelayTheCall(t *testing.T) {
	logger := log.New()
	release := make(chan struct{})
	logger.SetHandler(blockingSlowLog{release: release})
	srv := NewServer(1, false, false, false, logger, time.Millisecond)
	defer srv.Stop()
	defer close(release)
	require.NoError(t, srv.RegisterName("test", new(testService)))
	body := `{"jsonrpc":"2.0","id":1,"method":"test_sleep","params":[20000000]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("content-type", "application/json")
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeHTTP(w, req)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the call waited for the slow log writer")
	}
	require.Equal(t, http.StatusOK, w.Code)
}

// A chunked body of exactly the body limit must not leave a kept buffer larger than the limit.
func TestHTTPReusedBodyBufferStaysWithinTheLimit(t *testing.T) {
	const limit = 64 << 10 // a power of two from the 512-byte start, so the read buffer is full at the limit
	msg := `{"jsonrpc":"2.0","id":1,"method":"nosuch_method"}`
	srv := NewServer(1, false, false, false, log.New(), 0)
	defer srv.Stop()
	srv.SetBodyLimit(limit)
	srv.SetReuseBodyBuffer()
	body := io.MultiReader(strings.NewReader(msg), strings.NewReader(strings.Repeat(" ", limit-len(msg))))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", body)
	req.Header.Set("content-type", "application/json")
	require.EqualValues(t, -1, req.ContentLength)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.LessOrEqual(t, cap(srv.bodyBuf.take()), limit+1)
}

// TestBodyBufferKeepsLargest checks that a smaller buffer given back does not replace a larger one.
func TestBodyBufferKeepsLargest(t *testing.T) {
	var b bodyBuffer
	b.put(make([]byte, 0, 100))
	b.put(make([]byte, 0, 10))
	require.Equal(t, 100, cap(b.take()))
	require.Nil(t, b.take())
	var none *bodyBuffer
	none.put(make([]byte, 1))
	require.Nil(t, none.take())
}

// TestReadAllBodyLyingSize checks that a declared size larger than the body does not
// drive an allocation before the bytes arrive.
func TestReadAllBodyLyingSize(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := readAllBody(strings.NewReader("{}"), nil, MaxRequestContentLength, untrustedUpfront, 0)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, "{}", string(got))
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(2*smallBodyLimit))
}

// chunkReader returns at most chunk bytes per Read, and EOF with the last bytes when eofWithData.
type chunkReader struct {
	data        []byte
	chunk       int
	eofWithData bool
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p[:min(len(p), r.chunk)], r.data)
	r.data = r.data[n:]
	if r.eofWithData && len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

// TestReadAllBodyLarge checks bodies around and above smallBodyLimit with true, missing and
// lying sizes, and the final buffer bound for a true size.
func TestReadAllBodyLarge(t *testing.T) {
	lim := int(smallBodyLimit)
	for _, n := range []int{lim - 1, lim, lim + 1, 2*lim - 1, 2 * lim, 2*lim + 1, 4 * lim, 5*lim + 300_000, 8 * lim} {
		want := make([]byte, n)
		for i := range want {
			want[i] = byte(i * 7)
		}
		for _, size := range []int{n, 0, n / 2, n * 2, lim} {
			for _, chunk := range []int{1 << 15, 4093, 1 << 20} {
				for _, eof := range []bool{false, true} {
					got, err := readAllBody(&chunkReader{data: want, chunk: chunk, eofWithData: eof}, nil, size, untrustedUpfront, 0)
					require.NoError(t, err)
					require.True(t, bytes.Equal(want, got), "n %d size %d chunk %d: content differs", n, size, chunk)
					if size == n {
						require.Equal(t, max(n+1, 512), cap(got), "n %d true size", n)
					}
				}
			}
		}
	}
}

// capReader sees each buffer readAllBody offers: its capacity is the bytes read so far plus len(p).
type capReader struct {
	data     []byte
	read     int
	maxRatio float64
	lastCap  int
	grows    int
}

func (r *capReader) Read(p []byte) (int, error) {
	if c := r.read + len(p); c != r.lastCap {
		if r.lastCap != 0 {
			r.grows++
		}
		r.lastCap = c
	}
	if r.read >= int(smallBodyLimit) {
		r.maxRatio = max(r.maxRatio, float64(r.read+len(p))/float64(r.read))
	}
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p[:min(len(p), 1<<15)], r.data)
	r.data, r.read = r.data[n:], r.read+n
	return n, nil
}

// TestReadAllBodyGrowthBound checks that past smallBodyLimit the buffer stays within 2.5x of
// the bytes read, with and without a declared size.
func TestReadAllBodyGrowthBound(t *testing.T) {
	n := 5*int(smallBodyLimit) + 300_000
	for _, size := range []int{n, 0, 1 << 25} {
		r := &capReader{data: make([]byte, n)}
		_, err := readAllBody(r, nil, size, untrustedUpfront, 0)
		require.NoError(t, err)
		require.LessOrEqual(t, r.maxRatio, 2.5, "size %d", size)
	}
}

// TestReadAllBodyTrueSizeGrows checks that a body with a true size grows no more often than it must.
func TestReadAllBodyTrueSizeGrows(t *testing.T) {
	lim := int(smallBodyLimit)
	big := 5*lim + 300_000
	for _, tc := range []struct{ n, upfront, grows int }{
		{lim, untrustedUpfront, 0},
		{lim + 1, untrustedUpfront, 0},
		{2*lim + 10, untrustedUpfront, 1},
		{big, untrustedUpfront, 3},
		{big, big, 0}, // a trusted size is read into one buffer
	} {
		r := &capReader{data: make([]byte, tc.n)}
		got, err := readAllBody(r, nil, tc.n, tc.upfront, 0)
		require.NoError(t, err)
		require.Len(t, got, tc.n)
		require.Equal(t, tc.grows, r.grows, "n %d upfront %d", tc.n, tc.upfront)
		require.Equal(t, tc.n+1, cap(got), "n %d upfront %d", tc.n, tc.upfront)
	}
}

// A reader that gives more than the limit, such as the JSON built from a GET query, still grows the buffer by
// doubling past the limit.
func TestReadAllBodyPastTheLimit(t *testing.T) {
	const limit, n = 1000, 100_000
	r := &capReader{data: make([]byte, n)}
	got, err := readAllBody(r, nil, 0, untrustedUpfront, limit)
	require.NoError(t, err)
	require.Len(t, got, n)
	require.Less(t, r.grows, 20)
}

// TestReadAllBodyError checks that a read failure is reported rather than
// treated as the end of the body.
func TestReadAllBodyError(t *testing.T) {
	_, err := readAllBody(&errReader{}, nil, 0, untrustedUpfront, 0)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

type errReader struct{}

func (*errReader) Read([]byte) (int, error) { return 0, io.ErrClosedPipe }

// barrierService holds every call until n of them are in flight, so a batch whose items
// stopped running concurrently cannot complete.
type barrierService struct {
	n       int
	release chan struct{}

	mu      sync.Mutex
	arrived int
}

func (b *barrierService) Wait(ctx context.Context) (int, error) {
	b.mu.Lock()
	b.arrived++
	arrived := b.arrived
	if arrived == b.n {
		close(b.release)
	}
	b.mu.Unlock()

	select {
	case <-b.release:
		return arrived, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// An HTTP batch runs its items on their own goroutines even though the request itself is
// answered on the serving goroutine.
func TestHTTPBatchRunsItemsConcurrently(t *testing.T) {
	const n = 4
	srv := NewServer(n, false /* traceRequests */, false /* debugSingleRequest */, false /* disableStreaming */, log.New(), 100)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("barrier", &barrierService{n: n, release: make(chan struct{})}))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	items := make([]string, n)
	for i := range items {
		items[i] = fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"barrier_wait"}`, i+1)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL, strings.NewReader("["+strings.Join(items, ",")+"]"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var answers []struct {
		ID    int             `json:"id"`
		Error json.RawMessage `json:"error"`
	}
	require.NoError(t, json.Unmarshal(raw, &answers))
	require.Len(t, answers, n)
	for _, a := range answers {
		require.Nil(t, a.Error, "item %d did not reach the barrier, so batch items ran one after another", a.ID)
	}
}

func TestHTTPContentLengthForBufferedResponse(t *testing.T) {
	logger := log.New()
	srv := NewServer(50, false /* traceRequests */, false /* debugSingleRequests */, false /* disableStreaming */, logger, 100)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("test", new(testService)))
	require.NoError(t, srv.RegisterName("mid", largeRespService{8 * 1024}))
	require.NoError(t, srv.RegisterName("big", largeRespService{4 * jsonstream.FlushThreshold}))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	post := func(body string) (contentLength int64, transferEncoding []string, answer string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.ContentLength, resp.TransferEncoding, string(raw)
	}

	// Above net/http's 2KB auto-buffer and below FlushThreshold, so only this change can set the length.
	length, encoding, answer := post(`{"jsonrpc":"2.0","id":1,"method":"mid_largeResp"}`)
	require.Greater(t, length, int64(8*1024))
	require.Empty(t, encoding)
	require.Equal(t, int(length), len(answer))

	length, encoding, _ = post(`{"jsonrpc":"2.0","id":2,"method":"big_largeResp"}`)
	require.Equal(t, int64(-1), length)
	require.Equal(t, []string{"chunked"}, encoding)
}

// http.Server's WriteTimeout starts when the request headers are read, so it
// bounds computing the response as well as writing it. A method that is merely
// slow then loses a connection that is perfectly healthy, and the caller sees
// an empty body rather than a verdict.
func TestHTTPSlowMethodKeepsItsConnection(t *testing.T) {
	logger := log.New()
	srv := newTestServer(logger)
	defer srv.Stop()

	ts := httptest.NewUnstartedServer(srv)
	ts.Config.WriteTimeout = 200 * time.Millisecond
	ts.Start()
	defer ts.Close()

	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"test_sleep","params":[%d]}`, 800*time.Millisecond)
	resp, err := ts.Client().Post(ts.URL, "application/json", strings.NewReader(body)) //nolint:noctx
	require.NoError(t, err)
	defer resp.Body.Close()

	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(got), `"result"`)
}

type longOpService struct{}

func (longOpService) InProgress() error {
	return &longop.InProgressError{ID: "op-1", Op: "setHead to 100", Elapsed: 90 * time.Second}
}

// SetHead mirrors debug_setHead's signature: the operation id is a trailing
// pointer, which is what makes it optional on the wire.
func (longOpService) SetHead(_ context.Context, number hexutil.Uint64, operationID *string) (string, error) {
	if operationID == nil {
		return fmt.Sprintf("%d/none", uint64(number)), nil
	}
	return fmt.Sprintf("%d/%s", uint64(number), *operationID), nil
}

// The soak calls debug_setHead with an id and re-issues on -32002, so both
// arities have to parse. A trailing pointer argument is only optional if
// nothing rejects the shorter call.
func TestOptionalOperationIdAcceptsBothArities(t *testing.T) {
	logger := log.New()
	srv := newTestServer(logger)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("longop", longOpService{}))

	ts := httptest.NewServer(srv)
	defer ts.Close()

	for _, tc := range []struct{ name, params, want string }{
		{"without an id", `["0x64"]`, `"result":"100/none"`},
		{"with an id", `["0x64","soak-2-mode_d"]`, `"result":"100/soak-2-mode_d"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"longop_setHead","params":%s}`, tc.params)
			resp, err := ts.Client().Post(ts.URL, "application/json", strings.NewReader(body)) //nolint:noctx
			require.NoError(t, err)
			defer resp.Body.Close()

			got, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Contains(t, string(got), tc.want)
		})
	}
}

// A caller that has to ask again needs to recognise that from the reply alone,
// so the in-progress error has to survive the wire as a code, not as prose.
func TestInProgressReachesTheClientAsACode(t *testing.T) {
	logger := log.New()
	srv := newTestServer(logger)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("longop", longOpService{}))

	ts := httptest.NewServer(srv)
	defer ts.Close()

	body := `{"jsonrpc":"2.0","id":1,"method":"longop_inProgress","params":[]}`
	resp, err := ts.Client().Post(ts.URL, "application/json", strings.NewReader(body)) //nolint:noctx
	require.NoError(t, err)
	defer resp.Body.Close()

	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(got), `"code":-32002`)
	require.Contains(t, string(got), `"id":"op-1"`)
}

func TestBatchNotificationGetsNoReply(t *testing.T) {
	srv := newTestServer(log.Root())
	defer srv.Stop()

	body := `[{"jsonrpc":"2.0","method":"test_streamEcho","params":["x"]},` +
		`{"jsonrpc":"2.0","method":"test_echo","params":["x",1]},` +
		`{"jsonrpc":"2.0","id":1,"method":"test_streamEcho","params":["y"]}]`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	require.JSONEq(t, `[{"jsonrpc":"2.0","id":1,"result":"y"}]`, rec.Body.String())
}

// echoRequest returns a test_echo call padded to exactly size bytes.
func echoRequest(size int) string {
	const head, tail = `{"jsonrpc":"2.0","id":1,"method":"test_echo","params":["`, `",3]}`
	return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
}

// TestHTTPBodyBudget pins that a body is charged for the bytes past smallBodyLimit it has
// sent, that the charge is refused once the budget is full, that a small body is never
// charged, and that the charge is released once the request is served.
func TestHTTPBodyBudget(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	const sent = 2 * smallBodyLimit // what each stalled body sends; the first smallBodyLimit of it is free
	srv.ingress.limit = 2 * (sent - smallBodyLimit)

	newRequest := func(body io.Reader, length int64) *http.Request {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", body)
		req.Header.Set("Content-Type", contentType)
		req.ContentLength = length
		return req
	}

	// Two bodies send their bytes and then stall, so together they hold the whole budget.
	var served sync.WaitGroup
	var pipes []*io.PipeWriter
	for range 2 {
		pr, pw := io.Pipe()
		pipes = append(pipes, pw)
		served.Go(func() { srv.ServeHTTP(httptest.NewRecorder(), newRequest(pr, MaxRequestContentLength)) })
		go func() { _, _ = pw.Write(make([]byte, sent)) }()
	}
	require.Eventually(t, func() bool { return srv.ingress.used.Load() == srv.ingress.limit }, 5*time.Second, time.Millisecond)

	// A third body is refused once its bytes past smallBodyLimit arrive.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, newRequest(strings.NewReader(echoRequest(int(smallBodyLimit)+1)), smallBodyLimit+1))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Contains(t, rec.Body.String(), ErrMsgServerOverloaded)

	// A small body is not charged.
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, newRequest(strings.NewReader(echoRequest(100)), 100))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"result"`)

	// Serving a request releases its charge.
	pipes[0].Close()
	require.Eventually(t, func() bool { return srv.ingress.used.Load() == srv.ingress.limit/2 }, 5*time.Second, time.Millisecond)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, newRequest(strings.NewReader(echoRequest(int(sent))), sent))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"result"`)

	pipes[1].Close()
	served.Wait()
	require.Zero(t, srv.ingress.used.Load())
}

// TestHTTPDeclaredBodyIsChargedAsRead pins that a body declaring the cap holds no budget
// until its bytes arrive, so declaring a size costs nothing and buys nothing.
func TestHTTPDeclaredBodyIsChargedAsRead(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	pr, pw := io.Pipe()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", pr)
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = MaxRequestContentLength
	served := make(chan struct{})
	go func() {
		defer close(served)
		srv.ServeHTTP(httptest.NewRecorder(), req)
	}()

	require.Zero(t, srv.ingress.used.Load())
	_, err := pw.Write(make([]byte, smallBodyLimit+1))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return srv.ingress.used.Load() == 1 }, 5*time.Second, time.Millisecond)

	pw.Close()
	<-served
	require.Zero(t, srv.ingress.used.Load())
}

// TestHTTPUndeclaredBodyBudget pins that a body without a content length is charged for
// its bytes past smallBodyLimit, and not before.
func TestHTTPUndeclaredBodyBudget(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	srv.ingress.limit = MaxRequestContentLength
	require.True(t, srv.ingress.acquire(MaxRequestContentLength)) // another body holds the whole budget

	serve := func(size int) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(echoRequest(size)))
		req.Header.Set("Content-Type", contentType)
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}
	rec := serve(int(smallBodyLimit))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"result"`)

	rec = serve(int(smallBodyLimit) + 1)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.Contains(t, rec.Body.String(), ErrMsgServerOverloaded)

	srv.ingress.release(MaxRequestContentLength)
	rec = serve(int(smallBodyLimit) + 1)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `"result"`)
	require.Zero(t, srv.ingress.used.Load())
}

func TestHTTPGetQueryWithInvalidIDIsAParseError(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?method=test_rets&id=not-json", nil)
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "-32700")
}

func TestHTTPUnsubscribeReportsUnknownSubscription(t *testing.T) {
	srv := newTestServer(log.New())
	defer srv.Stop()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	body := `{"jsonrpc":"2.0","id":1,"method":"nftest_unsubscribe","params":["0x1"]}`
	req, err := http.NewRequestWithContext(t.Context(), "POST", ts.URL, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	var msg jsonrpcMessage
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&msg))
	require.NotNil(t, msg.Error)
	require.Equal(t, ErrSubscriptionNotFound.Error(), msg.Error.Message)
}

func TestHTTPRequestValidationContentTypes(t *testing.T) {
	for _, tc := range []struct {
		contentType string
		want        int
	}{
		{"application/json; charset=utf-8", 0},
		{"Application/JSON", 0},
		{"application/json-rpc", 0},
		{"application/jsonrequest", 0},
		{"application/json;", 0},
		{"application/jsonx", http.StatusUnsupportedMediaType},
		{"text/plain", http.StatusUnsupportedMediaType},
	} {
		t.Run(tc.contentType, func(t *testing.T) {
			confirmRequestValidationCode(t, http.MethodPost, tc.contentType, 0, tc.want)
		})
	}
}
