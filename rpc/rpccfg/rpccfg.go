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

package rpccfg

import (
	"runtime"
	"time"

	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/db/datadir"
)

// HTTPTimeouts represents the configuration params for the HTTP RPC server.
type HTTPTimeouts struct {
	// ReadTimeout is the maximum duration for reading the entire
	// request, including the body.
	//
	// Because ReadTimeout does not let Handlers make per-request
	// decisions on each request body's acceptable deadline or
	// upload rate, most users will prefer to use
	// ReadHeaderTimeout. It is valid to use them both.
	ReadTimeout time.Duration

	// WriteTimeout is the maximum duration before timing out
	// writes of the response. It is reset whenever a new
	// request's header is read. Like ReadTimeout, it does not
	// let Handlers make decisions on a per-request basis.
	WriteTimeout time.Duration

	// IdleTimeout is the maximum amount of time to wait for the
	// next request when keep-alives are enabled. If IdleTimeout
	// is zero, the value of ReadTimeout is used. If both are
	// zero, ReadHeaderTimeout is used.
	IdleTimeout time.Duration
}

// DefaultHTTPTimeouts represents the default timeout values used if further
// configuration is not provided.
var DefaultHTTPTimeouts = HTTPTimeouts{
	ReadTimeout:  30 * time.Second,
	WriteTimeout: 30 * time.Minute,
	IdleTimeout:  120 * time.Second,
}

const (
	DefaultEvmCallTimeout            = 5 * time.Minute
	DefaultOverlayGetLogsTimeout     = 5 * time.Minute
	DefaultOverlayReplayBlockTimeout = 10 * time.Second
	DefaultRpcTxSyncDefaultTimeout   = 25 * time.Second
	DefaultRpcTxSyncMaxTimeout       = 1 * time.Minute
	DefaultGasCap                    = 50_000_000
	DefaultSubscriptionLimit         = 1024      // concurrent subscriptions one connection may hold, as in reth
	DefaultTraceLimit                = 512 << 20 // bytes of traces one trace_* request may hold, about 512 MiB of answer
)

type BaseApiConfig struct {
	EvmCallTimeout    time.Duration // 0 → DefaultEvmCallTimeout
	Dirs              datadir.Dirs
	BlockRangeLimit   int
	GetLogsMaxResults int
	LogQueryLimit     int
	TraceLimit        int // Bytes of traces one trace_* or ots_traceTransaction request may hold; 0 = no limit
	TraceConcurrency  int // trace_* and ots_traceTransaction requests traced at once, the rest wait; 0 = no limit
}

// DefaultTraceConcurrency is the default number of trace_* and ots_traceTransaction requests traced at once, for a
// --rpc.trace.limit of limit bytes.
func DefaultTraceConcurrency(limit int) int {
	return traceConcurrency(runtime.GOMAXPROCS(0), estimate.TotalMemory(), limit)
}

// traceConcurrency is the cores less two, at least two, as reth does, but at most one per four times limit of memory:
// a request at the limit takes about three times it while it is answered, which leaves a quarter of the memory to the
// node. A limit of 0, no limit, counts as DefaultTraceLimit. A memory of 0 is unknown and leaves the cores.
func traceConcurrency(procs int, memory uint64, limit int) int {
	n := max(procs-2, 2)
	if memory == 0 {
		return n
	}
	if limit <= 0 {
		limit = DefaultTraceLimit
	}
	return min(n, max(int(memory/4/uint64(limit)), 1))
}

// EthApiConfig defines the configurable parameters for EthAPI
type EthApiConfig struct {
	GasCap                      uint64
	FeeCap                      float64
	ReturnDataLimit             int
	AllowUnprotectedTxs         bool
	MaxGetProofRewindBlockCount int
	SubscribeLogsChannelSize    int
	RpcTxSyncDefaultTimeout     time.Duration
	RpcTxSyncMaxTimeout         time.Duration
}

// DebugApiConfig defines the configurable parameters for the debug_ namespace
type DebugApiConfig struct {
	GasCap            uint64
	GethCompatibility bool // Geth-compatible storage iteration order for debug_storageRangeAt
}

// DefaultDebugApiConfig returns the DebugApiConfig used outside the RPC daemon
// (e.g. block-test runners), where no HttpCfg is available.
func DefaultDebugApiConfig() *DebugApiConfig {
	return &DebugApiConfig{GasCap: DefaultGasCap}
}

// TraceApiConfig defines the configurable parameters for the trace_ namespace
type TraceApiConfig struct {
	GasCap        uint64
	Compatibility bool // Bug for bug compatibility with OpenEthereum
}

// GraphQLApiConfig defines the configurable parameters for the GraphQL API
type GraphQLApiConfig struct {
	GasCap          uint64
	ReturnDataLimit int
}

// OverlayApiConfig defines the configurable parameters for the overlay_ namespace
type OverlayApiConfig struct {
	GasCap                    uint64
	OverlayGetLogsTimeout     time.Duration
	OverlayReplayBlockTimeout time.Duration
}

var SlowLogBlackList = []string{
	"eth_getBlock", "eth_getBlockByNumber", "eth_getBlockByHash", "eth_getHeaderByNumber", "eth_getHeaderByHash", "eth_blockNumber",
	"erigon_blockNumber", "erigon_getHeaderByNumber", "erigon_getHeaderByHash", "erigon_getBlockByTimestamp",
	"eth_call",
}
