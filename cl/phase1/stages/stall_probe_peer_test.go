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

package stages

import (
	"context"

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type stallRangePeer struct {
	chainTipAncestorSentinel
}

func (s *stallRangePeer) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return s.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{Pid: ancestorPeer, Topic: req.Topic, Data: req.Data})
}
