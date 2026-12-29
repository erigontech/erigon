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

package jsonrpc

import (
	"context"
	"encoding/json"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// TraceAPI RPC interface into tracing API
type TraceAPI interface {
	// Ad-hoc (see ./trace_adhoc.go)

	ReplayBlockTransactions(ctx context.Context, blockNr rpc.BlockNumberOrHash, traceTypes []string, traceConfig *config.TraceConfig) ([]*TraceCallResult, error)
	ReplayTransaction(ctx context.Context, txHash common.Hash, traceTypes []string, traceConfig *config.TraceConfig) (*TraceCallResult, error)
	Call(ctx context.Context, call TraceCallParam, types []string, blockNr *rpc.BlockNumberOrHash, callConfig *TraceCallConfig, blockOverrides *ethapi.BlockOverrides) (*TraceCallResult, error)
	CallMany(ctx context.Context, calls json.RawMessage, blockNr *rpc.BlockNumberOrHash, callConfig *TraceCallConfig, blockOverrides *ethapi.BlockOverrides) ([]*TraceCallResult, error)
	RawTransaction(ctx context.Context, encodedTx hexutil.Bytes, traceTypes []string) (*TraceCallResult, error)

	// Filtering (see ./trace_filtering.go)

	Transaction(ctx context.Context, txHash common.Hash, traceConfig *config.TraceConfig) (ParityTraces, error)
	Get(ctx context.Context, txHash common.Hash, traceAddress []hexutil.Uint64, traceConfig *config.TraceConfig) (*ParityTrace, error)
	Block(ctx context.Context, blockNr rpc.BlockNumber, traceConfig *config.TraceConfig) (ParityTraces, error)
	Filter(ctx context.Context, req TraceFilterRequest, traceConfig *config.TraceConfig, stream *jsonstream.Stream) error
}

var _ TraceAPI = (*TraceAPIImpl)(nil)

// TraceAPIImpl is implementation of the TraceAPI interface based on remote Db access
type TraceAPIImpl struct {
	*BaseAPI
	kv            kv.TemporalRoDB
	gasCap        uint64
	compatibility bool // Bug for bug compatiblity with OpenEthereum
	gasOnFailure  bool // Query frames report gas even when Parity would omit the result.
}

// NewTraceAPI returns NewTraceAPI instance
func NewTraceAPI(base *BaseAPI, kv kv.TemporalRoDB, cfg *rpccfg.TraceApiConfig) *TraceAPIImpl {
	return &TraceAPIImpl{
		BaseAPI:       base,
		kv:            kv,
		gasCap:        cfg.GasCap,
		compatibility: cfg.Compatibility,
	}
}

// traceRPC serves the trace namespace. It decodes the positional block overrides of trace_call
// and trace_callMany with checkedBlockOverrides, so an unknown member is an error.
type traceRPC struct{ *TraceAPIImpl }

func (api traceRPC) Call(ctx context.Context, call TraceCallParam, types []string, blockNr *rpc.BlockNumberOrHash, callConfig *TraceCallConfig, blockOverrides *checkedBlockOverrides) (*TraceCallResult, error) {
	return api.TraceAPIImpl.Call(ctx, call, types, blockNr, callConfig, (*ethapi.BlockOverrides)(blockOverrides))
}

func (api traceRPC) CallMany(ctx context.Context, calls json.RawMessage, blockNr *rpc.BlockNumberOrHash, callConfig *TraceCallConfig, blockOverrides *checkedBlockOverrides) ([]*TraceCallResult, error) {
	return api.TraceAPIImpl.CallMany(ctx, calls, blockNr, callConfig, (*ethapi.BlockOverrides)(blockOverrides))
}
