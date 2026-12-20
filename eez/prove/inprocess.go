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

package prove

import (
	"context"

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/internal/inproc"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// NewInProcess returns a client of the prover server in the same process, as
// Dial does of a remote one. Messages pass by pointer, so neither side may
// change one once sent.
func NewInProcess(server provepb.ProverServer, attester common.Address, vkey common.Hash) *Client {
	return newClient(directProver{server}, attester, vkey)
}

// directProver is the client of a server in the same process; call options
// have no effect.
type directProver struct{ server provepb.ProverServer }

func (p directProver) ProveStream(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[provepb.ClientFrame, provepb.ServerFrame], error) {
	return inproc.Stream(ctx, func(s *inproc.Server[provepb.ClientFrame, provepb.ServerFrame]) error { return p.server.ProveStream(s) }), nil
}
