// Copyright 2015 The go-ethereum Authors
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
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v4"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

const (
	MaxRequestContentLength = 1024 * 1024 * 32 // 32MB
	contentType             = "application/json"
	jwtTokenExpiry          = 60 * time.Second
)

// https://www.jsonrpc.org/historical/json-rpc-over-http.html#id13
var acceptedContentTypes = []string{contentType, "application/json-rpc", "application/jsonrequest"}

type httpConn struct {
	client    *http.Client
	url       string
	closeOnce sync.Once
	closeCh   chan any
	mu        sync.Mutex // protects headers
	headers   http.Header
	auth      HTTPAuth
}

// httpConn implements ServerCodec, but it is treated specially by Client
// and some methods don't work. The panic() stubs here exist to ensure
// this special treatment is correct.

func (hc *httpConn) WriteJSON(context.Context, any) error {
	panic("writeJSON called on httpConn")
}

func (hc *httpConn) peerInfo() PeerInfo {
	panic("peerInfo called on httpConn")
}

func (hc *httpConn) remoteAddr() string {
	return hc.url
}

func (hc *httpConn) ReadBatch(int) ([]*jsonrpcMessage, bool, error) {
	<-hc.closeCh
	return nil, false, io.EOF
}

func (hc *httpConn) takeRelease() func() { return nil }

func (hc *httpConn) Close() {
	hc.closeOnce.Do(func() { close(hc.closeCh) })
}

func (hc *httpConn) closed() <-chan any {
	return hc.closeCh
}

// DialHTTPWithClient creates a new RPC client that connects to an RPC server over HTTP
// using the provided HTTP Client.
func DialHTTPWithClient(endpoint string, client *http.Client, logger log.Logger) (*Client, error) {
	// Sanity check URL so we don't end up with a client that will fail every request.
	_, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}

	cfg := &clientConfig{httpClient: client}
	return newClient(context.Background(), newClientTransportHTTP(endpoint, cfg), logger)
}

// DialHTTP creates a new RPC client that connects to an RPC server over HTTP.
func DialHTTP(endpoint string, logger log.Logger) (*Client, error) {
	return DialHTTPWithClient(endpoint, nil, logger)
}

func newClientTransportHTTP(endpoint string, cfg *clientConfig) reconnectFunc {
	headers := make(http.Header, 2+len(cfg.httpHeaders))
	headers.Set("accept", contentType)
	headers.Set("content-type", contentType)
	setHeaders(headers, cfg.httpHeaders)

	client := cfg.httpClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}

	hc := &httpConn{
		client:  client,
		headers: headers,
		url:     endpoint,
		auth:    cfg.httpAuth,
		closeCh: make(chan any),
	}
	return func(context.Context) (ServerCodec, error) {
		return hc, nil
	}
}

// NewContextWithHeaders wraps the given context, adding HTTP headers. These headers will
// be applied by Client when making a request using the returned context.
func NewContextWithHeaders(ctx context.Context, h http.Header) context.Context {
	if len(h) == 0 {
		return ctx
	}
	prev, _ := ctx.Value(mdHeaderKey{}).(http.Header)
	return context.WithValue(ctx, mdHeaderKey{}, setHeaders(setHeaders(http.Header{}, prev), h))
}

type mdHeaderKey struct{}

// headersFromContext is used to extract http.Header from context.
func headersFromContext(ctx context.Context) http.Header {
	source, _ := ctx.Value(mdHeaderKey{}).(http.Header)
	return source
}

// setHeaders sets all headers from src in dst.
func setHeaders(dst http.Header, src http.Header) http.Header {
	for key, values := range src {
		dst[http.CanonicalHeaderKey(key)] = values
	}
	return dst
}

func (c *Client) sendHTTP(ctx context.Context, op *requestOp, msg any) error {
	hc := c.writeConn.(*httpConn)
	respBody, err := hc.doRequest(ctx, msg)
	if err != nil {
		return err
	}
	var respMsg jsonrpcMessage
	if err := json.Unmarshal(respBody, &respMsg); err != nil {
		return err
	}
	op.resp <- []*jsonrpcMessage{&respMsg}
	return nil
}

func (c *Client) sendBatchHTTP(ctx context.Context, op *requestOp, msgs []*jsonrpcMessage) error {
	hc := c.writeConn.(*httpConn)
	respBody, err := hc.doRequest(ctx, msgs)
	if err != nil {
		return err
	}
	var respMsgs []*jsonrpcMessage
	if err := json.Unmarshal(respBody, &respMsgs); err != nil {
		return err
	}
	op.resp <- respMsgs
	return nil
}

func (hc *httpConn) doRequest(ctx context.Context, msg any) ([]byte, error) {
	body, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", hc.url, io.NopCloser(bytes.NewReader(body)))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }

	// set headers
	hc.mu.Lock()
	req.Header = hc.headers.Clone()
	hc.mu.Unlock()
	setHeaders(req.Header, headersFromContext(ctx))
	if hc.auth != nil {
		if err := hc.auth(req.Header); err != nil {
			return nil, err
		}
	}

	// do request
	resp, err := hc.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	// read the response body
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, HTTPError{Status: resp.Status, StatusCode: resp.StatusCode, Body: respBody}
	}

	if len(respBody) == 0 {
		return nil, errors.New("empty response from JSON-RPC server")
	}

	return respBody, nil
}

// httpServerConn turns a HTTP connection into a Conn.
type httpServerConn struct {
	io.Reader
	io.Writer
	r *http.Request
}

// upfront is how much of a declared body size readAllBody may allocate before the bytes arrive.
// The body is read into bodyBuf's buffer when it is big enough, and the buffer goes back once the message is handled.
func newHTTPServerConn(r *http.Request, w io.Writer, body io.Reader, upfront, limit int, bodyBuf *bodyBuffer) ServerCodec {
	conn := &httpServerConn{Writer: w, r: r}
	// if the request is a GET request, and the body is empty, we turn the request into fake json rpc request, see below
	// https://www.jsonrpc.org/historical/json-rpc-over-http.html#encoded-parameters
	// we however allow for non base64 encoded parameters to be passed
	var encodeErr error
	if r.Method == http.MethodGet && r.ContentLength == 0 {
		// default id 1
		id := `1`
		id_up := r.URL.Query().Get("id")
		if id_up != "" {
			id = id_up
		}
		method_up := r.URL.Query().Get("method")
		params, _ := url.QueryUnescape(r.URL.Query().Get("params"))
		param := []byte(params)
		if pb, err := base64.URLEncoding.DecodeString(params); err == nil {
			param = pb
		}
		buf := new(bytes.Buffer)
		encodeErr = json.NewEncoder(buf).Encode(jsonrpcMessage{
			ID:     json.RawMessage(id),
			Method: method_up,
			Params: param,
		})
		conn.Reader = buf
	} else {
		// it's a post request or whatever, so just process it like normal
		conn.Reader = body
	}
	// The body holds one message, so it can be read in one go and checked once.
	// ServeHTTP holds the body's budget charge for the whole request.
	readFrame := func() ([]byte, func(), error) {
		if encodeErr != nil {
			return nil, nil, encodeErr
		}
		frame, err := readAllBody(conn, bodyBuf.take(), int(max(r.ContentLength, 0)), upfront, limit)
		if err != nil {
			bodyBuf.put(frame)
			return nil, nil, err
		}
		if skipJSONSpace(frame, 0) == len(frame) {
			bodyBuf.put(frame)
			// An empty body carries no message, which is not an error. The decoder
			// used to report this as EOF and callers rely on that.
			return nil, nil, io.EOF
		}
		if bodyBuf == nil {
			return frame, nil, nil
		}
		return frame, func() { bodyBuf.put(frame) }, nil
	}
	return newFuncCodec(conn, newJSONEncoder(conn), nil, readFrame)
}

// untrustedUpfront keeps an unauthenticated declared size within the uncharged smallBodyLimit.
const untrustedUpfront = int(smallBodyLimit) + 1

// readAllBody reads r to the end. size is the declared body size, 0 when unknown.
// A declared size costs the peer nothing until the bytes arrive, so it sizes the buffer only
// up to upfront bytes. Past that each step doubles the bytes already read, or goes
// straight to size+1 when that is at most 2.5x of them, so an honest body has no small last step.
// The byte past the size lets a body of exactly size bytes see EOF without one more grow.
// buf is read into when it has the capacity readAllBody would allocate. limit, when positive, is
// the most a body gives, so one step grows the buffer at most to limit+1. A reader that gives more,
// such as the JSON built from a GET query, grows on past it as with no limit.
func readAllBody(r io.Reader, buf []byte, size, upfront, limit int) ([]byte, error) {
	if want := max(min(size, upfront)+1, 512); cap(buf) < want {
		buf = make([]byte, 0, want)
	}
	buf = buf[:0]
	for {
		if len(buf) == cap(buf) {
			grow := len(buf)
			if rest := size + 1 - len(buf); rest > 0 && rest <= grow+grow/2 {
				grow = rest
			}
			if limit > 0 && len(buf) <= limit {
				grow = min(grow, limit+1-len(buf))
			}
			next := make([]byte, len(buf), len(buf)+grow)
			copy(next, buf)
			buf = next
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf, nil
			}
			return buf, err
		}
	}
}

// Close does nothing and always returns nil.
func (t *httpServerConn) Close() error { return nil }

// RemoteAddr returns the peer address of the underlying connection.
func (t *httpServerConn) RemoteAddr() string {
	return t.r.RemoteAddr
}

// SetWriteDeadline does nothing and always returns nil.
func (t *httpServerConn) SetWriteDeadline(time.Time) error { return nil }

// httpOverloadedKey signals that the server rejected this request as overloaded: the inner DB
// gate (kv.ErrReadTxLimitExceeded) or the ingress byte budget.
type httpOverloadedKey struct{}

func withOverloadedFlag(ctx context.Context) (context.Context, *atomic.Bool) {
	flag := new(atomic.Bool)
	return context.WithValue(ctx, httpOverloadedKey{}, flag), flag
}

// SetOverloadedFlag marks the current HTTP request as overloaded.
func SetOverloadedFlag(ctx context.Context) {
	if flag, _ := ctx.Value(httpOverloadedKey{}).(*atomic.Bool); flag != nil {
		flag.Store(true)
	}
}

// overloadedBody is precomputed; id is null because the request has not been parsed yet.
var overloadedBody = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32005,"message":"` + ErrMsgServerOverloaded + `"}}` + "\n")

// WriteOverloadedResponse writes HTTP 503 + JSON-RPC -32005 for the outer admission gate.
func WriteOverloadedResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Retry-After", "1")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write(overloadedBody)
}

// perWriteDeadlineWriter re-arms the connection's write deadline on each write.
type perWriteDeadlineWriter struct {
	http.ResponseWriter
	rc    *http.ResponseController
	bound time.Duration
}

// withPerWriteDeadline moves http.Server's write deadline off the call and onto
// each write. The server arms that deadline when it reads the request headers,
// so it bounds producing the response as well as sending it, and a method that
// is merely slow loses a connection that is perfectly healthy. Re-armed per
// write it means what it says: how long sending the response may take.
func withPerWriteDeadline(w http.ResponseWriter, r *http.Request) http.ResponseWriter {
	srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server)
	if !ok || srv.WriteTimeout <= 0 {
		return w
	}
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Time{}); err != nil {
		return w
	}
	return &perWriteDeadlineWriter{ResponseWriter: w, rc: rc, bound: srv.WriteTimeout}
}

func (w *perWriteDeadlineWriter) arm() {
	_ = w.rc.SetWriteDeadline(time.Now().Add(w.bound))
}

func (w *perWriteDeadlineWriter) Write(b []byte) (int, error) {
	w.arm()
	return w.ResponseWriter.Write(b)
}

func (w *perWriteDeadlineWriter) WriteHeader(code int) {
	w.arm()
	w.ResponseWriter.WriteHeader(code)
}

func (w *perWriteDeadlineWriter) Flush() {
	w.arm()
	_ = w.rc.Flush()
}

// Unwrap lets http.NewResponseController reach the real writer.
func (w *perWriteDeadlineWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *perWriteDeadlineWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if hj, ok := w.ResponseWriter.(http.Hijacker); ok {
		return hj.Hijack()
	}
	return nil, nil, errors.New("http.Hijacker interface is not supported")
}

// ServeHTTP serves JSON-RPC requests over HTTP.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Permit dumb empty requests for remote health-checks (AWS)
	if r.Method == http.MethodGet && r.ContentLength == 0 && r.URL.RawQuery == "" {
		w.WriteHeader(http.StatusOK)
		return
	}
	if code, err := validateRequest(r, s.bodyLimit); err != nil {
		http.Error(w, err.Error(), code)
		return
	}

	// Don't serve if server is stopped.
	if !s.run.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	body := s.ingress.reader(io.LimitReader(r.Body, s.bodyLimit))
	defer body.release()

	// Create request-scoped context.
	connInfo := PeerInfo{Transport: "http", RemoteAddr: r.RemoteAddr}
	connInfo.HTTP.Version = r.Proto
	connInfo.HTTP.Host = r.Host
	connInfo.HTTP.Origin = r.Header.Get("Origin")
	connInfo.HTTP.UserAgent = r.Header.Get("User-Agent")
	ctx := r.Context()
	ctx = context.WithValue(ctx, peerInfoContextKey{}, connInfo)
	ctx, overloaded := withOverloadedFlag(ctx)

	// All checks passed, create a codec that reads directly from the request body
	// until EOF, writes the response to w, and orders the server to process a
	// single request.

	// The context might be cancelled if the client's connection was closed while waiting for ServeHTTP.
	if common.FastContextErr(ctx) != nil {
		// TODO: introduce an log message for all possible cases
		// s.logger.Warn("rpc.Server.ServeHTTP: client connection was lost. Check if the server is able to keep up with the request rate.", "url", r.URL.String())
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	if s.debugSingleRequest {
		if v := r.Header.Get(dbg.HTTPHeader); v == "true" {
			ctx = dbg.WithDebug(ctx, true)
		}
	}

	w.Header().Set("Content-Type", contentType)
	sent := &sentWriter{w: withPerWriteDeadline(w, r)}
	upfront := untrustedUpfront
	if s.trustContentLength {
		upfront = int(s.bodyLimit)
	}
	codec := newHTTPServerConn(r, sent, body, upfront, int(s.bodyLimit), s.bodyBuf)
	defer codec.Close()
	var stream *jsonstream.Stream
	if !s.disableStreaming {
		stream = jsonstream.Get(sent)
		defer jsonstream.Put(stream)
	}

	errorMsg := s.serveSingleRequest(ctx, codec, stream)
	if errorMsg != nil {
		if overloaded.Load() {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		if err := codec.WriteJSON(ctx, errorMsg); err != nil {
			s.logger.Warn("rpc: response not delivered", "url", r.URL.String(), "err", err)
		}
		return
	}

	if !s.disableStreaming {
		// Codec writes (batches) never share a request with a buffered answer, so a non-empty buffer is the whole response.
		if !sent.sent && len(stream.Buffer()) > 0 {
			w.Header().Set("Content-Length", strconv.Itoa(len(stream.Buffer())))
		}
		// If the inner DB gate rejected the request, the JSON-RPC error body is already
		// buffered in the stream. Set 503 before flushing so the status is correct.
		if overloaded.Load() && !sent.sent {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		if err := stream.Flush(); err != nil {
			// The status is already sent, so this is the only place a truncated
			// reply can show up.
			undeliveredGauge.Inc()
			if common.FastContextErr(ctx) != nil {
				s.logger.Trace("rpc: client stopped reading", "url", r.URL.String())
			} else {
				s.logger.Warn("rpc: response not delivered", "url", r.URL.String(), "err", err)
			}
		}
	}
}

// validateRequest returns a non-zero response code and error message if the
// request is invalid.
func validateRequest(r *http.Request, bodyLimit int64) (int, error) {
	if r.Method == http.MethodPut || r.Method == http.MethodDelete {
		return http.StatusMethodNotAllowed, errors.New("method not allowed")
	}
	if r.ContentLength > bodyLimit {
		err := fmt.Errorf("content length too large (%d>%d)", r.ContentLength, bodyLimit)
		return http.StatusRequestEntityTooLarge, err
	}
	if r.Method == http.MethodOptions {
		return 0, nil
	}
	// GET calls need the content type too: a cross-site page can send a GET without a CORS
	// preflight, but not one carrying this header.
	// Check content-type
	ct := r.Header.Get("Content-Type")
	if ct == contentType {
		return 0, nil
	}
	if mt, _, err := mime.ParseMediaType(ct); err == nil {
		if slices.Contains(acceptedContentTypes, mt) {
			return 0, nil
		}
	}
	// Invalid content-type
	err := fmt.Errorf("invalid content type, only %s is supported", contentType)
	return http.StatusUnsupportedMediaType, err
}

func CheckJwtSecret(w http.ResponseWriter, r *http.Request, jwtSecret []byte) bool {
	if err := ValidateJWT(r, jwtSecret); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return false
	}
	return true
}

func ValidateJWT(r *http.Request, jwtSecret []byte) error {
	var tokenStr string
	// Check if JWT signature is correct
	if auth := r.Header.Get("Authorization"); len(auth) >= 7 && strings.EqualFold(auth[:7], "bearer ") {
		tokenStr = auth[7:]
	}

	if len(tokenStr) == 0 {
		return errors.New("missing token")
	}

	keyFunc := func(token *jwt.Token) (any, error) {
		return jwtSecret, nil
	}
	claims := jwt.RegisteredClaims{}
	// We explicitly set only HS256 allowed, and also disables the
	// claim-check: the RegisteredClaims internally requires 'iat' to
	// be no later than 'now', but we allow for a bit of drift.
	token, err := jwt.ParseWithClaims(tokenStr, &claims, keyFunc,
		jwt.WithValidMethods([]string{"HS256"}),
		jwt.WithoutClaimsValidation())

	switch {
	case err != nil:
		return err
	case !token.Valid:
		return errors.New("invalid token")
	case !claims.VerifyExpiresAt(time.Now(), false): // optional
		return errors.New("token is expired")
	case claims.IssuedAt == nil:
		return errors.New("missing issued-at")
	case time.Since(claims.IssuedAt.Time) > jwtTokenExpiry:
		return errors.New("stale token")
	case time.Until(claims.IssuedAt.Time) > jwtTokenExpiry:
		return errors.New("future token")
	default:
		return nil
	}
}

type sentWriter struct {
	w    io.Writer
	sent bool
}

func (s *sentWriter) Write(p []byte) (int, error) {
	s.sent = true
	return s.w.Write(p)
}
