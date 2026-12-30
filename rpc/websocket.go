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
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/coder/websocket"
	mapset "github.com/deckarep/golang-set/v3"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

const (
	wsPingInterval        = 60 * time.Second
	wsPingWriteTimeout    = 5 * time.Second
	wsRefusalWriteTimeout = 100 * time.Millisecond
	wsMessageSizeLimit    = MaxRequestContentLength
	heldWriteLimit        = int(64 * datasize.KB) // held bytes past which a coalesced batch writes out early
)

// WebsocketHandler returns a handler that serves JSON-RPC to WebSocket connections.
//
// allowedOrigins should be a comma-separated list of allowed origin URLs.
// To allow connections with any origin, pass "*".
func (s *Server) WebsocketHandler(allowedOrigins []string, jwtSecret []byte, compression bool, logger log.Logger) http.Handler {
	validateOrigin := wsHandshakeValidator(allowedOrigins, logger)

	compressionMode := websocket.CompressionDisabled
	if compression {
		compressionMode = websocket.CompressionContextTakeover
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if jwtSecret != nil && !CheckJwtSecret(w, r, jwtSecret) {
			return
		}
		// Validate origin before upgrading. Rejecting here avoids the cost of
		// the WebSocket handshake for disallowed origins.
		if !validateOrigin(r) {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		hw := &hijackRecorder{ResponseWriter: w}
		conn, err := websocket.Accept(hw, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true, // origin already validated above
			CompressionMode:    compressionMode,
		})
		if err != nil {
			logger.Warn("WebSocket upgrade failed", "err", err)
			return
		}
		codec := newWebsocketCodec(conn, hw.conn, &s.ingress, s.bodyLimit, r.Host, r.Header, r.RemoteAddr)
		// Tag the connection context so BeginRo of a local database fails fast
		// (ErrReadTxLimitExceeded) instead of blocking indefinitely when the DB semaphore is full.
		// r.Context() remains valid for the lifetime of the WebSocket session because
		// the HTTP handler goroutine blocks inside ServeCodecWithContext until the
		// connection closes.
		ctx := kv.WithRequestAcquire(r.Context())
		s.ServeCodecWithContext(ctx, codec)
	})
}

// wsHandshakeValidator returns a handler that verifies the origin during the
// websocket upgrade process. When a '*' is specified as an allowed origins all
// connections are accepted.
func wsHandshakeValidator(allowedOrigins []string, logger log.Logger) func(*http.Request) bool {
	origins := mapset.NewSet[string]()
	allowAllOrigins := false

	for _, origin := range allowedOrigins {
		if origin == "*" {
			allowAllOrigins = true
		}
		if origin != "" {
			origins.Add(origin)
		}
	}
	// allow localhost if no allowedOrigins are specified.
	if len(origins.ToSlice()) == 0 {
		origins.Add("http://localhost")
		origins.Add("http://127.0.0.1")
		origins.Add("http://[::1]")
		if hostname, err := os.Hostname(); err == nil {
			origins.Add("http://" + hostname)
		}
	}
	logger.Trace(fmt.Sprintf("Allowed origin(s) for WS RPC interface %v", origins.ToSlice()))

	f := func(req *http.Request) bool {
		// Skip origin verification if no Origin header is present. The origin check
		// is supposed to protect against browser based attacks. Browsers always set
		// Origin. Non-browser software can put anything in origin and checking it doesn't
		// provide additional security.
		if _, ok := req.Header["Origin"]; !ok {
			return true
		}
		// Verify origin against whitelist.
		origin := strings.ToLower(req.Header.Get("Origin"))
		if allowAllOrigins || originIsAllowed(origins, origin, logger) {
			return true
		}
		logger.Warn("Rejected WebSocket connection", "origin", origin)
		return false
	}

	return f
}

type wsHandshakeError struct {
	err    error
	status string
}

func (e wsHandshakeError) Error() string {
	s := e.err.Error()
	if e.status != "" {
		s += " (HTTP status " + e.status + ")"
	}
	return s
}

func (e wsHandshakeError) Unwrap() error {
	return e.err
}

func originIsAllowed(allowedOrigins mapset.Set[string], browserOrigin string, logger log.Logger) bool {
	for _, origin := range allowedOrigins.ToSlice() {
		if ruleAllowsOrigin(origin, browserOrigin, logger) {
			return true
		}
	}
	return false
}

func ruleAllowsOrigin(allowedOrigin string, browserOrigin string, logger log.Logger) bool {
	var (
		allowedScheme, allowedHostname, allowedPort string
		browserScheme, browserHostname, browserPort string
		err                                         error
	)
	allowedScheme, allowedHostname, allowedPort, err = parseOriginURL(allowedOrigin)
	if err != nil {
		logger.Warn("Error parsing allowed origin specification", "spec", allowedOrigin, "err", err)
		return false
	}
	browserScheme, browserHostname, browserPort, err = parseOriginURL(browserOrigin)
	if err != nil {
		logger.Warn("Error parsing browser 'Origin' field", "Origin", browserOrigin, "err", err)
		return false
	}
	if allowedScheme != "" && allowedScheme != browserScheme {
		return false
	}
	if allowedHostname != "" && allowedHostname != browserHostname {
		return false
	}
	if allowedPort != "" && allowedPort != browserPort {
		return false
	}
	return true
}

func parseOriginURL(origin string) (string, string, string, error) {
	parsedURL, err := url.Parse(strings.ToLower(origin))
	if err != nil {
		return "", "", "", err
	}
	var scheme, hostname, port string
	if strings.Contains(origin, "://") {
		scheme = parsedURL.Scheme
		hostname = parsedURL.Hostname()
		port = parsedURL.Port()
	} else {
		scheme = ""
		hostname = parsedURL.Scheme
		port = parsedURL.Opaque
		if hostname == "" {
			hostname = origin
		}
	}
	return scheme, hostname, port, nil
}

// DialWebsocket creates a new RPC client that communicates with a JSON-RPC server
// that is listening on the given endpoint.
//
// The context is used for the initial connection establishment. It does not
// affect subsequent interactions with the client.
func DialWebsocket(ctx context.Context, endpoint, origin string, logger log.Logger) (*Client, error) {
	cfg := new(clientConfig)
	if origin != "" {
		cfg.headers().Set("origin", origin)
	}
	connect, err := newClientTransportWS(endpoint, cfg)
	if err != nil {
		return nil, err
	}
	return newClient(ctx, connect, logger)
}

func newClientTransportWS(endpoint string, cfg *clientConfig) (reconnectFunc, error) {
	dialOpts := cfg.wsDialOptions
	dialURL, urlHeader, err := wsClientHeaders(endpoint, "")
	if err != nil {
		return nil, err
	}
	header := make(http.Header)
	for _, h := range []http.Header{dialOpts.HTTPHeader, urlHeader, cfg.httpHeaders} {
		setHeaders(header, h)
	}
	readLimit := cmp.Or(cfg.wsMessageSizeLimit, wsMessageSizeLimit)

	connect := func(ctx context.Context) (ServerCodec, error) {
		header := header.Clone()
		if cfg.httpAuth != nil {
			if err := cfg.httpAuth(header); err != nil {
				return nil, err
			}
		}
		opts := dialOpts
		opts.HTTPHeader = header
		conn, resp, err := websocket.Dial(ctx, dialURL, &opts)
		if err != nil {
			// Only close resp.Body on error; on success the connection owns it.
			hErr := wsHandshakeError{err: err}
			if resp != nil {
				hErr.status = resp.Status
				resp.Body.Close()
			}
			return nil, hErr
		}
		codec := NewWebsocketCodec(conn, dialURL, header, dialURL)
		conn.SetReadLimit(readLimit)
		return codec, nil
	}
	return connect, nil
}

func wsClientHeaders(endpoint, origin string) (string, http.Header, error) {
	endpointURL, err := url.Parse(endpoint)
	if err != nil {
		return endpoint, nil, err
	}
	header := make(http.Header)
	if origin != "" {
		header.Add("origin", origin)
	}
	if endpointURL.User != nil {
		b64auth := base64.StdEncoding.EncodeToString([]byte(endpointURL.User.String()))
		header.Add("authorization", "Basic "+b64auth)
		endpointURL.User = nil
	}
	return endpointURL.String(), header, nil
}

// wsConnAdapter adapts coder/websocket.Conn to satisfy the deadlineCloser interface
// used by jsonCodec. A write deadline set by jsonCodec bounds the next write: on the
// hijacked socket on the server side, as a context deadline on the client side.
type wsConnAdapter struct {
	conn     *websocket.Conn
	netConn  *heldConn      // the hijacked socket on the server side, nil on the client side
	budget   *ingressBudget // the server's, nil on the client side
	mu       sync.Mutex
	deadline time.Time
	refusal  string // why the server closes the connection, if the client is at fault
}

// hijackRecorder keeps the socket websocket.Accept hijacks, so writes can bound it directly.
type hijackRecorder struct {
	http.ResponseWriter
	conn *heldConn
}

func (h *hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(h.ResponseWriter).Hijack()
	if err != nil {
		return c, rw, err
	}
	h.conn = &heldConn{Conn: c}
	rw.Writer.Reset(h.conn)
	return h.conn, rw, nil
}

// heldConn holds back its writes while a batch is open, so the batch leaves in one socket write.
type heldConn struct {
	net.Conn
	mu      sync.Mutex
	batches int
	held    *bytes.Buffer
	ending  bool // nothing is held back anymore

	deadlineMu   sync.Mutex
	lastDeadline time.Time // no write deadline goes past it, when set
}

func (c *heldConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if last := c.lastDeadline; !last.IsZero() && (t.IsZero() || t.After(last)) {
		t = last
	}
	return c.Conn.SetWriteDeadline(t)
}

// endWrites writes out what is held, and lets no write last past the deadline.
func (c *heldConn) endWrites(deadline time.Time) {
	c.deadlineMu.Lock()
	c.lastDeadline = deadline
	c.deadlineMu.Unlock()
	_ = c.SetWriteDeadline(deadline) // also ends a blocked write, which holds the lock below
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ending = true
	if c.held != nil {
		_ = c.flushLocked()
	}
}

func (c *heldConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.batches == 0 || c.ending {
		return c.Conn.Write(p)
	}
	if len(p) >= heldWriteLimit { // holding it saves no socket write, only copies it
		if c.held != nil {
			if err := c.flushLocked(); err != nil {
				return 0, err
			}
		}
		return c.Conn.Write(p)
	}
	if c.held == nil {
		c.held = pool.GetBuffer()
	}
	c.held.Write(p)
	if c.held.Len() < heldWriteLimit {
		return len(p), nil
	}
	return len(p), c.flushLocked()
}

func (c *heldConn) hold() {
	c.mu.Lock()
	c.batches++
	c.mu.Unlock()
}

// release ends a batch and writes out all held bytes, those of other open batches too: bytes
// leave in the order they were written either way.
func (c *heldConn) release(deadline time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batches--
	if c.held == nil {
		return nil
	}
	if err := c.SetWriteDeadline(deadline); err != nil {
		return err
	}
	defer c.SetWriteDeadline(time.Time{}) //nolint:errcheck
	return c.flushLocked()
}

func (c *heldConn) flushLocked() error {
	_, err := c.Conn.Write(c.held.Bytes())
	pool.PutBuffer(c.held)
	c.held = nil
	return err
}

// WriteHeaderNow passes on the probe coder makes after writing the 101, so a writer that
// delays its header still sends it.
func (h *hijackRecorder) WriteHeaderNow() {
	if w, ok := h.ResponseWriter.(interface{ WriteHeaderNow() }); ok {
		w.WriteHeaderNow()
	}
}

func (a *wsConnAdapter) Close() error {
	a.mu.Lock()
	refusal := a.refusal
	a.mu.Unlock()
	if refusal != "" {
		if a.netConn == nil {
			return a.conn.CloseNow()
		}
		// Send the reason, but give the client no time: a write blocked on a client that does not
		// read ends soon, and the wait for the client's close frame ends at once.
		now := time.Now()
		a.netConn.endWrites(now.Add(wsRefusalWriteTimeout))
		_ = a.netConn.SetReadDeadline(now)
		return a.conn.Close(websocket.StatusPolicyViolation, refusal)
	}
	return a.conn.Close(websocket.StatusNormalClosure, "")
}

func (a *wsConnAdapter) SetWriteDeadline(t time.Time) error {
	a.mu.Lock()
	a.deadline = t
	a.mu.Unlock()
	return nil
}

func (a *wsConnAdapter) encode(v any) error {
	a.mu.Lock()
	dl := a.deadline
	a.mu.Unlock()

	// The deadline goes on the socket rather than the context when there is one: for a context
	// that can expire, coder arms a timer and a callback per frame, which doubled the cost of a
	// small notification. coder's own pongs and close frames carry their own 5s context, well
	// inside it.
	ctx := context.Background()
	if a.netConn != nil {
		if !dl.IsZero() {
			if err := a.netConn.SetWriteDeadline(dl); err != nil {
				return err
			}
			defer a.netConn.SetWriteDeadline(time.Time{}) //nolint:errcheck
		}
	} else if !dl.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, dl)
		defer cancel()
	}
	var data []byte
	switch r := v.(type) {
	case rawResponse:
		data = r
	case rawBatch:
		s := jsonstream.Get(nil)
		defer jsonstream.Put(s)
		r.writeTo(s)
		data = s.Buffer()
	default:
		marshaled, err := json.Marshal(v)
		if err != nil {
			return err
		}
		data = marshaled
	}
	err := a.conn.Write(ctx, websocket.MessageText, data)
	if err != nil && a.netConn != nil {
		// A write cut off by the socket deadline can leave half a frame. coder closes the
		// connection when a context expires; do the same.
		_ = a.conn.CloseNow()
	}
	return err
}

// readFrame returns the next message. Every websocket frame is one message, so
// it can be read in one go and checked once. On the server a message is charged to
// the ingress budget until its handler is done; one that does not fit closes the connection.
func (a *wsConnAdapter) readFrame() ([]byte, func(), error) {
	if a.budget == nil {
		_, data, err := a.conn.Read(context.Background())
		return data, nil, err
	}
	_, r, err := a.conn.Reader(context.Background())
	if err != nil {
		return nil, nil, err
	}
	body := a.budget.reader(r)
	data, err := readAllBody(body, nil, 0, 0, 0)
	if err != nil {
		body.release()
		if errors.Is(err, errServerOverloaded) {
			// A graceful close drains the rest of the refused frame with no read
			// deadline, which a peer withholding it can stall; drop the socket instead.
			_ = a.conn.CloseNow()
		}
		return nil, nil, err
	}
	return data, body.release, nil
}

type websocketCodec struct {
	*jsonCodec
	conn    *websocket.Conn
	adapter *wsConnAdapter
	info    PeerInfo

	pingTimer *time.Timer
}

// NewWebsocketCodec wraps a coder websocket connection as a ServerCodec.
// remoteAddr should be r.RemoteAddr on the server side, or the endpoint URL on the client side.
func NewWebsocketCodec(conn *websocket.Conn, host string, req http.Header, remoteAddr string) ServerCodec {
	return newWebsocketCodec(conn, nil, nil, wsMessageSizeLimit, host, req, remoteAddr)
}

// newWebsocketCodec is NewWebsocketCodec with the hijacked socket, which bounds and coalesces
// server writes, the server's ingress budget and its body limit.
func newWebsocketCodec(conn *websocket.Conn, netConn *heldConn, budget *ingressBudget, readLimit int64, host string, req http.Header, remoteAddr string) *websocketCodec {
	conn.SetReadLimit(readLimit)
	adapter := &wsConnAdapter{conn: conn, netConn: netConn, budget: budget}
	wc := &websocketCodec{
		jsonCodec: newFuncCodec(adapter, adapter.encode, nil, adapter.readFrame),
		conn:      conn,
		adapter:   adapter,
		info: PeerInfo{
			Transport:  "ws",
			RemoteAddr: remoteAddr,
		},
	}
	wc.held = netConn
	wc.writeTimeout = wsPingInterval
	// Fill in connection details.
	wc.info.HTTP.Host = host
	if req != nil {
		wc.info.HTTP.Origin = req.Get("Origin")
		wc.info.HTTP.UserAgent = req.Get("User-Agent")
	}
	// ping reads wc.pingTimer, so the timer must not fire before the assignment:
	// create it unarmed, then arm it.
	wc.pingTimer = time.AfterFunc(math.MaxInt64, wc.ping)
	wc.pingTimer.Reset(wsPingInterval)
	return wc
}

func (wc *websocketCodec) Close() {
	wc.jsonCodec.Close()
	wc.pingTimer.Stop()
}

// refuse closes the connection. A codec with the hijacked socket also tells the client why.
func (wc *websocketCodec) refuse(reason string) {
	wc.adapter.mu.Lock()
	wc.adapter.refusal = reason
	wc.adapter.mu.Unlock()
	wc.Close()
}

func (wc *websocketCodec) peerInfo() PeerInfo {
	return wc.info
}

func (wc *websocketCodec) WriteJSON(ctx context.Context, v any) error {
	wc.resetPing()
	err := wc.jsonCodec.WriteJSON(ctx, v)
	if err == nil {
		wc.resetPing()
	}
	return err
}

// ping sends a ping frame once the connection has been idle for wsPingInterval.
func (wc *websocketCodec) ping() {
	pingCtx, cancel := context.WithTimeout(context.Background(), wsPingWriteTimeout)
	err := wc.conn.Ping(pingCtx)
	cancel()
	if err != nil {
		// coder/websocket leaves the connection open when the pong does not arrive in time.
		_ = wc.conn.CloseNow()
		return
	}
	wc.resetPing()
}

// resetPing checks closed after Reset: Close closes before its Stop, so a Reset
// racing with Close is undone by one of the two Stops.
func (wc *websocketCodec) resetPing() {
	wc.pingTimer.Reset(wsPingInterval)
	select {
	case <-wc.closed():
		wc.pingTimer.Stop()
	default:
	}
}
