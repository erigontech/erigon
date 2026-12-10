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

package telemetry

import (
	"bytes"
	"context"
	"io"
	"mime"
	"net/http"

	collogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// The exporters cap the response they read at the same size.
const maxAcknowledgementBytes = 4 << 20

// acknowledgement is the collector's answer, read on its way to the exporter: the exporters return a partial
// rejection as an error of an internal type.
type acknowledgement struct {
	observed  bool
	malformed bool
	rejected  int64
}

type acknowledgementKey struct{}

func acknowledgementFrom(ctx context.Context) *acknowledgement {
	a, _ := ctx.Value(acknowledgementKey{}).(*acknowledgement)
	return a
}

// rejectedOf returns false when there is no usable acknowledgement: none was read, or its count is outside the request.
func (a *acknowledgement) rejectedOf(sent int) (int, bool) {
	if !a.observed || a.malformed || a.rejected < 0 || a.rejected > int64(sent) {
		return 0, false
	}
	return int(a.rejected), true
}

func acknowledgeUnary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoker(ctx, method, req, reply, cc, opts...)
	if a := acknowledgementFrom(ctx); a != nil && err == nil {
		if response, ok := reply.(*collogpb.ExportLogsServiceResponse); ok {
			*a = acknowledgement{observed: true, rejected: response.GetPartialSuccess().GetRejectedLogRecords()}
		}
	}
	return err
}

type acknowledgingTransport struct {
	next http.RoundTripper
}

type replayedBody struct {
	io.Reader
	io.Closer
}

func (t acknowledgingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	a := acknowledgementFrom(req.Context())
	if err != nil || a == nil || resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp, err
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAcknowledgementBytes+1))
	// The exporter reads the same bytes after this; a failed read fails for it again.
	resp.Body = replayedBody{Reader: io.MultiReader(bytes.NewReader(body), resp.Body), Closer: resp.Body}
	*a = acknowledgement{observed: true}
	var response collogpb.ExportLogsServiceResponse
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch {
	case readErr != nil || len(body) > maxAcknowledgementBytes:
		a.malformed = true
	case len(body) == 0:
	case mediaType != "application/x-protobuf" || proto.Unmarshal(body, &response) != nil:
		a.malformed = true
	default:
		a.rejected = response.GetPartialSuccess().GetRejectedLogRecords()
	}
	return resp, nil
}
