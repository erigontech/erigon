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

package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/eez/l1"
)

// Recording holds what JSON-RPC and REST endpoints answered, by endpoint
// name and request, so that a run against them replays offline. A request
// asked again keeps each answer in order: an L1 head moves between asks.
type Recording struct {
	mu sync.Mutex
	// RPC maps "<endpoint> <method> <params>" to the responses without their
	// id: results or errors.
	RPC map[string][]json.RawMessage `json:"rpc"`
	// GET maps "<endpoint> <path>" to the response bodies.
	GET map[string][]json.RawMessage `json:"get"`
}

// NewRecording returns an empty recording.
func NewRecording() *Recording {
	return &Recording{RPC: map[string][]json.RawMessage{}, GET: map[string][]json.RawMessage{}}
}

// LoadRecording reads a recording Save wrote.
func LoadRecording(path string) (*Recording, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	z, err := zstd.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer z.Close()
	r := NewRecording()
	if err := json.NewDecoder(z).Decode(r); err != nil {
		return nil, fmt.Errorf("recording %s: %w", path, err)
	}
	return r, nil
}

// Save writes the recording to path, zstd-compressed. The window spans many
// blocks, whose execution witnesses share most of their nodes.
func (r *Recording) Save(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	z, err := zstd.NewWriter(f, zstd.WithEncoderLevel(zstd.SpeedBestCompression), zstd.WithWindowSize(8<<20))
	if err != nil {
		f.Close()
		return err
	}
	if err := json.NewEncoder(z).Encode(r); err != nil {
		f.Close()
		return err
	}
	if err := z.Close(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

type rpcRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

func rpcKey(endpoint string, q *rpcRequest) string {
	var params bytes.Buffer
	if len(q.Params) > 0 && json.Compact(&params, q.Params) != nil {
		params.Reset()
		params.Write(q.Params)
	}
	return endpoint + " " + q.Method + " " + params.String()
}

// decodeBatch decodes a JSON-RPC request or batch.
func decodeBatch[T any](body []byte) ([]T, bool, error) {
	body = bytes.TrimSpace(body)
	if len(body) > 0 && body[0] == '[' {
		var batch []T
		err := json.Unmarshal(body, &batch)
		return batch, true, err
	}
	var one T
	err := json.Unmarshal(body, &one)
	return []T{one}, false, err
}

func encodeBatch(out []rpcResponse, batch bool) ([]byte, error) {
	if batch {
		return json.Marshal(out)
	}
	return json.Marshal(out[0])
}

// Record returns a handler that forwards to upstream, an HTTP endpoint, and
// records the successful answers under endpoint.
func (r *Recording) Record(endpoint, upstream string) (http.Handler, error) {
	if u, err := url.Parse(upstream); err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%s endpoint %s: a recording forwards HTTP only", endpoint, l1.RedactURL(upstream))
	}
	base := strings.TrimSuffix(upstream, "/")
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// JSON-RPC posts to the root, upstream as given: a server may redirect
		// it without its trailing slash, and a redirected POST is followed as
		// a GET.
		target := upstream
		if uri := req.URL.RequestURI(); uri != "/" {
			target = base + uri
		}
		// The host is the configured upstream; the client picks only the path.
		up, err := http.NewRequestWithContext(req.Context(), req.Method, target, bytes.NewReader(body)) //nolint:gosec
		if err != nil {
			http.Error(w, l1.RedactTransport(err).Error(), http.StatusInternalServerError)
			return
		}
		up.Header = req.Header.Clone()
		// The transport then asks for and decompresses gzip itself.
		up.Header.Del("Accept-Encoding")
		resp, err := http.DefaultClient.Do(up) //nolint:gosec
		if err != nil {
			http.Error(w, l1.RedactTransport(err).Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		answer, err := io.ReadAll(resp.Body)
		if err != nil {
			http.Error(w, l1.RedactTransport(err).Error(), http.StatusBadGateway)
			return
		}
		if resp.StatusCode == http.StatusOK {
			r.store(endpoint, req, body, answer)
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(answer)
	}), nil
}

func (r *Recording) store(endpoint string, req *http.Request, body, answer []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.Method == http.MethodGet {
		if json.Valid(answer) {
			key := endpoint + " " + req.URL.RequestURI()
			r.GET[key] = append(r.GET[key], answer)
		}
		return
	}
	qs, _, err := decodeBatch[rpcRequest](body)
	if err != nil {
		return
	}
	rs, _, err := decodeBatch[rpcResponse](answer)
	if err != nil {
		return
	}
	byID := map[string]rpcResponse{}
	for _, a := range rs {
		byID[string(a.ID)] = a
	}
	for i := range qs {
		a, ok := byID[string(qs[i].ID)]
		if !ok {
			continue
		}
		a.ID, a.JSONRPC = nil, ""
		if enc, err := json.Marshal(a); err == nil {
			key := rpcKey(endpoint, &qs[i])
			r.RPC[key] = append(r.RPC[key], enc)
		}
	}
}

// Replay returns a handler answering what the recording holds for
// endpoint: the k-th ask of a request gets its k-th answer, the last once
// they run out. A request it does not hold gets a JSON-RPC error or a 404.
func (r *Recording) Replay(endpoint string) http.Handler {
	asked := map[string]int{}
	next := func(answers []json.RawMessage, key string) json.RawMessage {
		k := min(asked[key], len(answers)-1)
		asked[key]++
		return answers[k]
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if req.Method == http.MethodGet {
			key := endpoint + " " + req.URL.RequestURI()
			answers := r.GET[key]
			if len(answers) == 0 {
				http.NotFound(w, req)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(next(answers, "GET "+key))
			return
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		qs, batch, err := decodeBatch[rpcRequest](body)
		if err != nil || len(qs) == 0 {
			http.Error(w, "malformed JSON-RPC request", http.StatusBadRequest)
			return
		}
		out := make([]rpcResponse, len(qs))
		for i := range qs {
			key := rpcKey(endpoint, &qs[i])
			out[i] = rpcResponse{JSONRPC: "2.0", ID: qs[i].ID}
			answers := r.RPC[key]
			if len(answers) == 0 {
				if out[i].Error, err = json.Marshal(map[string]any{"code": -32000, "message": "not recorded: " + key}); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				continue
			}
			var a rpcResponse
			if err := json.Unmarshal(next(answers, key), &a); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			out[i].Result, out[i].Error = a.Result, a.Error
		}
		enc, err := encodeBatch(out, batch)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(enc)
	})
}

// Serve serves h on a loopback port and returns its URL and the function
// that stops it.
func Serve(ctx context.Context, h http.Handler) (string, func(), error) {
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String(), func() { _ = srv.Close() }, nil
}
