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

package jsonrpc

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
)

// WitnessSubscriptionOpts are the optional debug_subscribe("executionWitnesses") params.
// Encoding reserves a slot for a future "rlp" form; "" and "json" both select JSON.
type WitnessSubscriptionOpts struct {
	Encoding string `json:"encoding"`
}

// WitnessNotification is one debug_subscription("executionWitnesses") payload: the
// completed block's number and hash plus its witness.
type WitnessNotification struct {
	BlockNumber hexutil.Uint64          `json:"blockNumber"`
	BlockHash   common.Hash             `json:"blockHash"`
	Witness     *ExecutionWitnessResult `json:"witness"`
}

func (n WitnessNotification) MarshalFastJSONTo(s *jsonstream.Stream) error {
	s.WriteObjectStart()
	jsonstream.Text(s, "blockNumber", &n.BlockNumber)
	ethjson.Data(s, "blockHash", n.BlockHash[:])
	s.Field("witness")
	if err := n.Witness.MarshalFastJSONTo(s); err != nil {
		return err
	}
	s.WriteObjectEnd()
	return nil
}

func validateWitnessEncoding(opts *WitnessSubscriptionOpts) error {
	if opts == nil {
		return nil
	}
	switch opts.Encoding {
	case "", "json":
		return nil
	default:
		return &rpc.InvalidParamsError{Message: fmt.Sprintf("unsupported witness encoding %q (supported: json)", opts.Encoding)}
	}
}

var errWitnessSubscriptionNeedsCache = errors.New("executionWitnesses subscription requires the embedded eager witness cache (start the node with --witness.cache.blocks); use debug_executionWitness for on-demand witnesses")

// ExecutionWitnesses implements debug_subscribe("executionWitnesses"): every witness the
// eager cache builds after the subscription starts is pushed as a subscription
// notification. Fresh-only and stateless — no past witnesses are replayed.
//
// The stream is best-effort, not contiguous: catch-up bursts, skipped or failed builds
// and slow subscribers all leave holes. A client that needs every height watches
// blockNumber for gaps and re-requests them with debug_executionWitness.
func (api *DebugAPIImpl) ExecutionWitnesses(ctx context.Context, opts *WitnessSubscriptionOpts) (*rpc.Subscription, error) {
	if err := validateWitnessEncoding(opts); err != nil {
		return &rpc.Subscription{}, err
	}
	if api.witnessCache == nil {
		return &rpc.Subscription{}, errWitnessSubscriptionNeedsCache
	}
	return subscribeRPC(ctx,
		func() (<-chan witnessPush, func(), error) {
			ch := api.witnessCache.subscribe()
			return ch, func() { api.witnessCache.unsubscribe(ch) }, nil
		},
		func(emit func(payload any) error, p witnessPush) error {
			return emit(WitnessNotification{
				BlockNumber: hexutil.Uint64(p.num),
				BlockHash:   p.hash,
				Witness:     p.result,
			})
		},
		"[witness-feed] witness push channel was closed")
}
