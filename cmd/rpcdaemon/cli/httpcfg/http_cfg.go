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

package httpcfg

import (
	"net"
	"runtime"
	"time"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// DefaultDBReadConcurrency is the default MDBX read-tx semaphore size;
// rationale in DBReadConcurrencyFlag's usage.
func DefaultDBReadConcurrency() int {
	return min(max(10, runtime.GOMAXPROCS(-1)*64), 9_000)
}

// execPermanentReadTxs counts the long-lived read txs a parallel batch always
// holds beyond the worker count: the extra pool worker, the exec-loop and
// apply-loop txs, the block-loader tx and the commitment-calculator tx.
const execPermanentReadTxs = 5

// execReadAheadTxs counts the block read-ahead txs held on non-initial applying
// cycles — the steady tip-following mode — so they are counted with the fixed
// holders rather than eating into the reserve.
const execReadAheadTxs = 2

// dbReadTxsReserved is read-tx headroom kept above parallel exec's permanent
// holders. Without it a transient commitment/RPC reader can take the last slot
// a blocked permanent holder needs, deadlocking the pipeline.
const dbReadTxsReserved = 16

// RoTxsLimit sizes the MDBX read-tx semaphore for concurrent worker pools and
// reserved readers.
func RoTxsLimit(dbReadConcurrency, execWorkers, parallelCommitmentReaders, warmupWorkers, blockReadAheadWorkers int) int64 {
	limit := DefaultDBReadConcurrency()
	if dbReadConcurrency > 0 {
		limit = dbReadConcurrency
	}
	workerReaders := max(execWorkers, 0) + max(parallelCommitmentReaders, 0) + max(warmupWorkers, 0) + max(blockReadAheadWorkers, 0)
	return int64(max(limit, workerReaders+execPermanentReadTxs+execReadAheadTxs+dbReadTxsReserved))
}

type HttpCfg struct {
	Enabled bool

	GraphQLEnabled           bool
	WithDatadir              bool // Erigon's database can be read by separated processes on same machine - in read-only mode - with full support of transactions. It will share same "OS PageCache" with Erigon process.
	DataDir                  string
	Dirs                     datadir.Dirs
	AuthRpcHTTPListenAddress string
	TLSCertfile              string
	TLSCACert                string
	TLSKeyFile               string

	HttpServerEnabled       bool
	HttpURL                 string
	HttpListenAddress       string
	HttpPort                int
	HttpCORSDomain          []string
	HttpVirtualHost         []string
	AuthRpcVirtualHost      []string
	HttpCompression         bool
	HttpCompressionLoopback bool

	HttpsServerEnabled bool
	HttpsURL           string
	HttpsListenAddress string
	HttpsPort          int
	HttpsCertfile      string
	HttpsKeyFile       string

	AuthRpcPort    int
	PrivateApiAddr string

	API                               []string
	Gascap                            uint64
	BlockRangeLimit                   int
	GetLogsMaxResults                 int
	LogQueryLimit                     int
	Feecap                            float64
	WebsocketPort                     int
	WebsocketEnabled                  bool
	WebsocketCompression              bool
	WebsocketSubscribeLogsChannelSize int
	RpcAllowListFilePath              string
	RpcBatchConcurrency               uint
	RpcStreamingDisable               bool
	RpcFiltersConfig                  rpchelper.FiltersConfig
	DBReadConcurrency                 int
	RpcMaxConcurrentRequests          int  // HTTP admission control limit; -1 = unlimited
	WsMaxConnections                  int  // WebSocket connection limit; 0 = unlimited
	TraceCompatibility                bool // Bug for bug compatibility for trace_ routines with OpenEthereum
	GethCompatibility                 bool // Geth-compatible storage iteration order for debug_storageRangeAt
	WitnessCacheBlocks                uint // Recent blocks to eagerly cache legacy debug_executionWitness results for; 0 disables (embedded RPC only)
	WitnessCacheHeadCapture           bool // Serve witnesses on a minimal node via head-capture (pinned parent commitment snapshot); cache-only (embedded RPC only)
	WitnessCacheMaxMB                 uint // Resident-memory cap (MB) for the witness cache; 0 = count-only
	TxPoolApiAddr                     string
	StateCache                        kvcache.CoherentConfig
	Snap                              ethconfig.BlocksFreezing
	Sync                              ethconfig.Sync

	// GRPC server
	GRPCServerEnabled      bool
	GRPCListenAddress      string
	GRPCPort               int
	GRPCHealthCheckEnabled bool

	// Socket Server
	SocketServerEnabled bool
	SocketListenUrl     string

	JWTSecretPath             string // Engine API Authentication
	TraceRequests             bool   // Print requests to logs at INFO level
	DebugSingleRequest        bool   // Print single-request-related debugging info to logs at INFO level
	HTTPTimeouts              rpccfg.HTTPTimeouts
	AuthRpcTimeouts           rpccfg.HTTPTimeouts
	EvmCallTimeout            time.Duration
	OverlayGetLogsTimeout     time.Duration
	OverlayReplayBlockTimeout time.Duration

	LogDirVerbosity string
	LogDirPath      string

	BatchLimit                  int  // Maximum number of requests in a batch
	SubscriptionLimit           int  // Maximum number of concurrent subscriptions per connection; 0 = unlimited
	ReturnDataLimit             int  // Maximum number of bytes returned from calls (like eth_call)
	AllowUnprotectedTxs         bool // Whether to allow non EIP-155 protected transactions  txs over RPC
	MaxGetProofRewindBlockCount int  // Max GetProof rewind block count
	// Ots API
	OtsMaxPageSize uint64

	RPCSlowLogThreshold time.Duration

	RpcTxSyncDefaultTimeout time.Duration // Default timeout for eth_sendRawTransactionSync
	RpcTxSyncMaxTimeout     time.Duration // Maximum timeout for eth_sendRawTransactionSync

	// GasPriceOracle holds the --gpo.* settings for eth_gasPrice and
	// eth_maxPriorityFeePerGas; nil means ethconfig.Defaults.GPO.
	GasPriceOracle *gaspricecfg.Config

	// Pre-created listeners for testing (avoids TOCTOU port races).
	// When set, these listeners are passed to StartHTTPEndpoint instead of binding a new port.
	HttpListener    net.Listener
	AuthRpcListener net.Listener
}

// RpcConcurrencyLimit returns how many RPC requests the HTTP server admits at once, 0 for any number:
// RpcMaxConcurrentRequests, or DBReadConcurrency when it is 0.
func (c *HttpCfg) RpcConcurrencyLimit() int64 {
	switch {
	case c.RpcMaxConcurrentRequests == -1:
		return 0
	case c.RpcMaxConcurrentRequests > 0:
		return int64(c.RpcMaxConcurrentRequests)
	default:
		return int64(c.DBReadConcurrency)
	}
}
