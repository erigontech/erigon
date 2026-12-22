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

package cli

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	grpcHealth "google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/rpcdaemon/graphql"
	"github.com/erigontech/erigon/cmd/rpcdaemon/health"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/cmd/utils/flags"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcache"
	kv2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/remotedb"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/stats"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/ethconfig/features"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/logging"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/node/rulesconfig"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"

	// Force-load native and js packages, to trigger registration
	_ "github.com/erigontech/erigon/execution/tracing/tracers/js"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/native"
)

var rootCmd = &cobra.Command{
	Use:   "rpcdaemon",
	Short: "rpcdaemon is JSON RPC server that connects to Erigon node for remote DB access",
}

var (
	stateCacheStr string
	eezEnabled    bool
)

func RootCommand() (*cobra.Command, *httpcfg.HttpCfg) {
	utils.CobraFlags(rootCmd, debug.Flags, utils.MetricFlags, logging.Flags)

	cfg := &httpcfg.HttpCfg{Sync: ethconfig.Defaults.Sync, Enabled: true, StateCache: kvcache.DefaultCoherentConfig}
	rootCmd.PersistentFlags().StringVar(&cfg.PrivateApiAddr, "private.api.addr", "127.0.0.1:9090", "Erigon's components (txpool, rpcdaemon, sentry, downloader, ...) can be deployed as independent Processes on same/another server. Then components will connect to erigon by this internal grpc API. Example: 127.0.0.1:9090")
	flags.DirVar(rootCmd.PersistentFlags(), &cfg.DataDir, "datadir", "", "path to Erigon working directory")
	rootCmd.PersistentFlags().BoolVar(&eezEnabled, eez.EnabledFlag.Name, false, "Enable EEZ support: the l2 config section, transaction type 0x76 and the EEZ rules engine")
	rootCmd.PersistentFlags().BoolVar(&cfg.GraphQLEnabled, "graphql", false, "enables graphql endpoint (disabled by default)")
	addGasPriceOracleFlags(rootCmd.PersistentFlags(), cfg)
	rootCmd.PersistentFlags().Uint64Var(&cfg.Gascap, utils.RpcGasCapFlag.Name, uint64(utils.RpcGasCapFlag.Value), utils.RpcGasCapFlag.Usage)

	rootCmd.PersistentFlags().StringVar(&cfg.RpcAllowListFilePath, utils.RpcAccessListFlag.Name, "", "Specify granular (method-by-method) API allowlist")
	rootCmd.PersistentFlags().UintVar(&cfg.RpcBatchConcurrency, utils.RpcBatchConcurrencyFlag.Name, 2, utils.RpcBatchConcurrencyFlag.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.RpcStreamingDisable, utils.RpcStreamingDisableFlag.Name, false, utils.RpcStreamingDisableFlag.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.DebugSingleRequest, utils.HTTPDebugSingleFlag.Name, false, utils.HTTPDebugSingleFlag.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.DBReadConcurrency, utils.DBReadConcurrencyFlag.Name, utils.DBReadConcurrencyFlag.Value, utils.DBReadConcurrencyFlag.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.RpcMaxConcurrentRequests, utils.RpcMaxConcurrentRequestsFlag.Name, utils.RpcMaxConcurrentRequestsFlag.Value, utils.RpcMaxConcurrentRequestsFlag.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.WsMaxConnections, utils.WsMaxConnectionsFlag.Name, utils.WsMaxConnectionsFlag.Value, utils.WsMaxConnectionsFlag.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.TraceCompatibility, "trace.compat", false, "Bug for bug compatibility with OE for trace_ routines")
	rootCmd.PersistentFlags().BoolVar(&cfg.GethCompatibility, "rpc.gethcompat", false, "Enables Geth-compatible storage iteration order for debug_storageRangeAt (sorted by keccak256 hash). Disabled by default for performance.")
	rootCmd.PersistentFlags().UintVar(&cfg.WitnessCacheBlocks, utils.WitnessCacheBlocksFlag.Name, utils.WitnessCacheBlocksFlag.Value, utils.WitnessCacheBlocksFlag.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.WitnessCacheHeadCapture, utils.WitnessCacheHeadCaptureFlag.Name, false, utils.WitnessCacheHeadCaptureFlag.Usage+" (standalone daemon parses this flag but does not act on it; head-capture runs embedded only)")
	rootCmd.PersistentFlags().UintVar(&cfg.WitnessCacheMaxMB, utils.WitnessCacheMaxMBFlag.Name, utils.WitnessCacheMaxMBFlag.Value, utils.WitnessCacheMaxMBFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.TxPoolApiAddr, "txpool.api.addr", "", "txpool api network address, for example: 127.0.0.1:9090 (default: use value of --private.api.addr)")

	rootCmd.PersistentFlags().StringVar(&stateCacheStr, "state.cache", "0MB", "Amount of data to store in StateCache (enabled if no --datadir set). Set 0 to disable StateCache. Defaults to 0MB RAM")
	rootCmd.PersistentFlags().BoolVar(&cfg.GRPCServerEnabled, "grpc", false, "Enable GRPC server")
	rootCmd.PersistentFlags().StringVar(&cfg.GRPCListenAddress, "grpc.addr", nodecfg.DefaultGRPCHost, "GRPC server listening interface")
	rootCmd.PersistentFlags().IntVar(&cfg.GRPCPort, "grpc.port", nodecfg.DefaultGRPCPort, "GRPC server listening port")
	rootCmd.PersistentFlags().BoolVar(&cfg.GRPCHealthCheckEnabled, "grpc.healthcheck", false, "Enable GRPC health check")
	rootCmd.PersistentFlags().Float64Var(&ethconfig.Defaults.RPCTxFeeCap, utils.RPCGlobalTxFeeCapFlag.Name, utils.RPCGlobalTxFeeCapFlag.Value, utils.RPCGlobalTxFeeCapFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.TLSCertfile, "tls.cert", "", "certificate for client side TLS handshake for GRPC")
	rootCmd.PersistentFlags().StringVar(&cfg.TLSKeyFile, "tls.key", "", "key file for client side TLS handshake for GRPC")
	rootCmd.PersistentFlags().StringVar(&cfg.TLSCACert, "tls.cacert", "", "CA certificate for client side TLS handshake for GRPC")

	rootCmd.PersistentFlags().StringSliceVar(&cfg.API, "http.api", []string{"eth", "erigon"}, "API's offered over the RPC interface: eth,erigon,web3,net,debug,trace,txpool,db,testing. Supported methods: https://github.com/erigontech/erigon/tree/main/cmd/rpcdaemon")

	rootCmd.PersistentFlags().BoolVar(&cfg.HttpServerEnabled, "http.enabled", true, "Enable HTTP server")
	rootCmd.PersistentFlags().StringVar(&cfg.HttpListenAddress, "http.addr", nodecfg.DefaultHTTPHost, "HTTP server listening interface")
	rootCmd.PersistentFlags().IntVar(&cfg.HttpPort, "http.port", nodecfg.DefaultHTTPPort, "HTTP server listening port")
	rootCmd.PersistentFlags().StringVar(&cfg.HttpURL, utils.HTTPURLFlag.Name, utils.HTTPURLFlag.Value, utils.HTTPURLFlag.Usage)
	rootCmd.PersistentFlags().StringSliceVar(&cfg.HttpCORSDomain, "http.corsdomain", []string{}, "Comma separated list of domains from which to accept cross origin requests (browser enforced)")
	rootCmd.PersistentFlags().StringSliceVar(&cfg.HttpVirtualHost, "http.vhosts", nodecfg.DefaultConfig.HTTPVirtualHosts, "Comma separated list of virtual hostnames from which to accept requests (server enforced). Accepts '*' wildcard.")
	rootCmd.PersistentFlags().BoolVar(&cfg.HttpCompression, "http.compression", true, "Enable http compression enabled by default. Use --http.compression=false to disable it")
	rootCmd.PersistentFlags().BoolVar(&cfg.HttpCompressionLoopback, utils.HttpCompressionLoopbackFlag.Name, utils.HttpCompressionLoopbackFlag.Value, utils.HttpCompressionLoopbackFlag.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.WebsocketEnabled, "ws", false, "Enable Websockets - Same port as HTTP[S]")
	rootCmd.PersistentFlags().BoolVar(&cfg.WebsocketCompression, "ws.compression", true, "Enable Websocket compression (RFC 7692) enabled by default is Websockets is enabled. Use --ws.compression=false to disable it")
	rootCmd.PersistentFlags().IntVar(&cfg.WebsocketPort, "ws.port", nodecfg.DefaultWSPort, "rpc WebSocket server listening port")
	rootCmd.PersistentFlags().BoolVar(&cfg.HttpsServerEnabled, utils.HTTPSEnabledFlag.Name, utils.HTTPSEnabledFlag.Value, utils.HTTPSEnabledFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.HttpsListenAddress, utils.HTTPSListenAddrFlag.Name, utils.HTTPSListenAddrFlag.Value, utils.HTTPSListenAddrFlag.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.HttpsPort, utils.HTTPSPortFlag.Name, utils.HTTPSPortFlag.Value, utils.HTTPSPortFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.HttpsURL, utils.HTTPSURLFlag.Name, utils.HTTPSURLFlag.Value, utils.HTTPSURLFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.HttpsCertfile, utils.HTTPSCertFlag.Name, utils.HTTPSCertFlag.Value, utils.HTTPSCertFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.HttpsKeyFile, utils.HTTPSKeyFlag.Name, utils.HTTPSKeyFlag.Value, utils.HTTPSKeyFlag.Usage)

	rootCmd.PersistentFlags().BoolVar(&cfg.SocketServerEnabled, utils.SocketEnabledFlag.Name, utils.SocketEnabledFlag.Value, utils.SocketEnabledFlag.Usage)
	rootCmd.PersistentFlags().StringVar(&cfg.SocketListenUrl, utils.SocketURLFlag.Name, utils.SocketURLFlag.Value, utils.SocketURLFlag.Usage)

	rootCmd.PersistentFlags().BoolVar(&cfg.TraceRequests, utils.HTTPTraceFlag.Name, false, "Trace HTTP requests with INFO level")
	rootCmd.PersistentFlags().DurationVar(&cfg.HTTPTimeouts.ReadTimeout, "http.timeouts.read", rpccfg.DefaultHTTPTimeouts.ReadTimeout, "Maximum duration for reading the entire request, including the body.")
	rootCmd.PersistentFlags().DurationVar(&cfg.HTTPTimeouts.WriteTimeout, "http.timeouts.write", rpccfg.DefaultHTTPTimeouts.WriteTimeout, "Maximum duration before timing out writes of the response. It is reset whenever a new request's header is read")
	rootCmd.PersistentFlags().DurationVar(&cfg.HTTPTimeouts.IdleTimeout, "http.timeouts.idle", rpccfg.DefaultHTTPTimeouts.IdleTimeout, "Maximum amount of time to wait for the next request when keep-alives are enabled. If http.timeouts.idle is zero, the value of http.timeouts.read is used")
	rootCmd.PersistentFlags().DurationVar(&cfg.EvmCallTimeout, "rpc.evmtimeout", rpccfg.DefaultEvmCallTimeout, "Maximum amount of time to wait for the answer from EVM call.")
	rootCmd.PersistentFlags().DurationVar(&cfg.OverlayGetLogsTimeout, "rpc.overlay.getlogstimeout", rpccfg.DefaultOverlayGetLogsTimeout, "Maximum amount of time to wait for the answer from the overlay_getLogs call.")
	rootCmd.PersistentFlags().DurationVar(&cfg.OverlayReplayBlockTimeout, "rpc.overlay.replayblocktimeout", rpccfg.DefaultOverlayReplayBlockTimeout, "Maximum amount of time to wait for the answer to replay a single block when called from an overlay_getLogs call.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxLogs, "rpc.subscription.filters.maxlogs", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxLogs, "Maximum number of logs to store per subscription.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxHeaders, "rpc.subscription.filters.maxheaders", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxHeaders, "Maximum number of block headers to store per subscription.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxTxs, "rpc.subscription.filters.maxtxs", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxTxs, "Maximum number of transactions to store per subscription.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxAddresses, "rpc.subscription.filters.maxaddresses", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxAddresses, "Maximum number of addresses accepted per log subscription.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxTopics, "rpc.subscription.filters.maxtopics", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxTopics, "Maximum number of topic alternatives accepted across all positions per log subscription.")
	rootCmd.PersistentFlags().DurationVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersTimeout, "rpc.subscription.filters.timeout", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersTimeout, "Timeout before idle filters are evicted. Defaults to 5m; set to 0 to disable eviction.")
	rootCmd.PersistentFlags().IntVar(&cfg.RpcFiltersConfig.RpcSubscriptionFiltersMaxSubscriptions, "rpc.subscription.filters.maxsubscriptions", rpchelper.DefaultFiltersConfig.RpcSubscriptionFiltersMaxSubscriptions, "Maximum number of live filters and subscriptions across all clients. Set to 0 to disable the limit.")
	rootCmd.PersistentFlags().IntVar(&cfg.BlockRangeLimit, utils.RpcBlockRangeLimit.Name, utils.RpcBlockRangeLimit.Value, utils.RpcBlockRangeLimit.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.GetLogsMaxResults, utils.RpcGetLogsMaxResults.Name, utils.RpcGetLogsMaxResults.Value, utils.RpcGetLogsMaxResults.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.LogQueryLimit, utils.RpcLogQueryLimit.Name, utils.RpcLogQueryLimit.Value, utils.RpcLogQueryLimit.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.BatchLimit, utils.RpcBatchLimit.Name, utils.RpcBatchLimit.Value, utils.RpcBatchLimit.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.SubscriptionLimit, utils.RpcSubscriptionLimit.Name, utils.RpcSubscriptionLimit.Value, utils.RpcSubscriptionLimit.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.ReturnDataLimit, utils.RpcReturnDataLimit.Name, utils.RpcReturnDataLimit.Value, utils.RpcReturnDataLimit.Usage)
	rootCmd.PersistentFlags().BoolVar(&cfg.AllowUnprotectedTxs, utils.AllowUnprotectedTxs.Name, utils.AllowUnprotectedTxs.Value, utils.AllowUnprotectedTxs.Usage)
	rootCmd.PersistentFlags().Uint64Var(&cfg.OtsMaxPageSize, utils.OtsSearchMaxCapFlag.Name, utils.OtsSearchMaxCapFlag.Value, utils.OtsSearchMaxCapFlag.Usage)
	rootCmd.PersistentFlags().DurationVar(&cfg.RPCSlowLogThreshold, utils.RPCSlowFlag.Name, utils.RPCSlowFlag.Value, utils.RPCSlowFlag.Usage)
	rootCmd.PersistentFlags().IntVar(&cfg.WebsocketSubscribeLogsChannelSize, utils.WSSubscribeLogsChannelSize.Name, utils.WSSubscribeLogsChannelSize.Value, utils.WSSubscribeLogsChannelSize.Usage)
	rootCmd.PersistentFlags().DurationVar(&cfg.RpcTxSyncDefaultTimeout, utils.RpcTxSyncDefaultTimeoutFlag.Name, utils.RpcTxSyncDefaultTimeoutFlag.Value, utils.RpcTxSyncDefaultTimeoutFlag.Usage)
	rootCmd.PersistentFlags().DurationVar(&cfg.RpcTxSyncMaxTimeout, utils.RpcTxSyncMaxTimeoutFlag.Name, utils.RpcTxSyncMaxTimeoutFlag.Value, utils.RpcTxSyncMaxTimeoutFlag.Usage)

	if err := rootCmd.MarkPersistentFlagFilename("rpc.accessList", "json"); err != nil {
		panic(err)
	}
	if err := rootCmd.MarkPersistentFlagDirname("datadir"); err != nil {
		panic(err)
	}

	rootCmd.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
		if err := utils.CheckCommitmentV3Env(); err != nil {
			return err
		}
		err := cfg.StateCache.CacheSize.UnmarshalText([]byte(stateCacheStr))
		if err != nil {
			return fmt.Errorf("state.cache value of %v is not valid", stateCacheStr)
		}

		err = cfg.StateCache.CodeCacheSize.UnmarshalText([]byte(stateCacheStr))
		if err != nil {
			return fmt.Errorf("state.cache value of %v is not valid", stateCacheStr)
		}

		cfg.WithDatadir = cfg.DataDir != ""
		if cfg.WithDatadir {
			cfg.Dirs = datadir.New(cfg.DataDir)
		}
		if cfg.TxPoolApiAddr == "" {
			cfg.TxPoolApiAddr = cfg.PrivateApiAddr
		}
		return nil
	}
	rootCmd.PersistentPostRunE = func(cmd *cobra.Command, args []string) error {
		debug.Exit()
		return nil
	}

	cfg.StateCache.MetricsLabel = "rpc"

	return rootCmd, cfg
}

type StateChangesClient interface {
	StateChanges(ctx context.Context, in *remoteproto.StateChangeRequest, opts ...grpc.CallOption) (remoteproto.KV_StateChangesClient, error)
}

func subscribeToStateChangesLoop(ctx context.Context, client StateChangesClient, cache kvcache.Cache) {
	go func() {
		for ctx.Err() == nil {
			err := subscribeToStateChanges(ctx, client, cache)
			if ctx.Err() != nil {
				return
			}
			if err != nil && !grpcutil.IsRetryLater(err) && !grpcutil.IsEndOfStream(err) {
				log.Warn("[rpcdaemon subscribeToStateChanges]", "err", err)
			}
			if common.Sleep(ctx, 3*time.Second) != nil {
				return
			}
		}
	}()
}

func subscribeToStateChanges(ctx context.Context, client StateChangesClient, cache kvcache.Cache) error {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.StateChanges(streamCtx, &remoteproto.StateChangeRequest{WithStorage: true, WithTransactions: false}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}
	for req, err := stream.Recv(); ; req, err = stream.Recv() {
		if err != nil {
			return err
		}
		if req == nil {
			return nil
		}

		cache.OnNewBlock(req)
	}
}

func checkDbCompatibility(ctx context.Context, db kv.RoDB, dirs datadir.Dirs) error {
	// DB schema version compatibility check
	var compatErr error
	var compatTx kv.Tx
	if compatTx, compatErr = db.BeginRo(ctx); compatErr != nil {
		return fmt.Errorf("open Ro Tx for DB schema compability check: %w", compatErr)
	}
	defer compatTx.Rollback()
	major, minor, patch, ok, err := rawdb.ReadDBSchemaVersion(compatTx)
	if err != nil {
		return fmt.Errorf("read version for DB schema compability check: %w", err)
	}
	if ok {
		var compatible bool
		dbSchemaVersion := &kv.DBSchemaVersion
		switch {
		case major != dbSchemaVersion.Major:
			compatible = false
		case minor != dbSchemaVersion.Minor:
			compatible = false
		default:
			compatible = true
		}
		if !compatible {
			return fmt.Errorf("incompatible DB Schema versions: reader %d.%d.%d, database %d.%d.%d",
				dbSchemaVersion.Major, dbSchemaVersion.Minor, dbSchemaVersion.Patch,
				major, minor, patch)
		}
		log.Info("DB schemas compatible", "reader", fmt.Sprintf("%d.%d.%d", dbSchemaVersion.Major, dbSchemaVersion.Minor, dbSchemaVersion.Patch),
			"database", fmt.Sprintf("%d.%d.%d", major, minor, patch))
	}
	compatTx.Rollback()
	return dbstate.CheckChaindataTrie(ctx, db, dirs)
}

func EmbeddedServices(ctx context.Context,
	erigonDB kv.RoDB, stateCacheCfg kvcache.CoherentConfig,
	rpcFiltersConfig rpchelper.FiltersConfig,
	blockReader dbservices.FullBlockReader, ethBackendServer remoteproto.ETHBACKENDServer, txPoolServer txpoolproto.TxpoolServer,
	miningServer txpoolproto.MiningServer, stateDiffClient StateChangesClient,
	logger log.Logger, events *shards.Events,
) (eth rpchelper.ApiBackend, txPool txpoolproto.TxpoolClient, mining txpoolproto.MiningClient, stateCache kvcache.Cache, ff *rpchelper.Filters) {
	switch {
	case stateCacheCfg.LocalCache != nil:
		// In-process: read state directly from SharedDomains overlay.
		// This replaces the coherent cache (kvcache) for embedded mode —
		// the overlay is always current, has zero memory overhead, and
		// doesn't need the StateChanges gRPC stream to stay coherent.
		stateCache = stateCacheCfg.LocalCache
	case stateCacheCfg.CacheSize > 0:
		// Remote RPCDaemon: use coherent cache fed by StateChanges stream.
		stateCache = kvcache.New(stateCacheCfg)
		subscribeToStateChangesLoop(ctx, stateDiffClient, stateCache)
	default:
		stateCache = kvcache.NewSnapshotBatchCache()
		subscribeToStateChangesLoop(ctx, stateDiffClient, stateCache)
	}

	directClient := direct.NewEthBackendClientDirect(ethBackendServer)

	eth = rpcservices.NewRemoteBackend(directClient, erigonDB, blockReader)

	txPool = direct.NewTxPoolClient(txPoolServer)
	mining = direct.NewMiningClient(miningServer)
	ff = rpchelper.New(ctx, rpcFiltersConfig, eth, txPool, mining, func() {}, logger, events)

	return
}

func checkDatadirCompatibility(dirs datadir.Dirs) error {
	// using salt files as proxy for empty directory or not
	ok, err := dbstate.CheckSaltFilesExist(dirs)
	if err != nil {
		return err
	}
	if !ok {
		return dbstate.ErrCannotStartWithoutSaltFiles
	}
	if _, _, _, err := utils.SetCommitmentV3FromFiles(dirs); err != nil {
		return err
	}
	return dbstate.CheckSnapshotsCompatibility(dirs)
}

// RemoteServices - use when RPCDaemon run as independent process. Still it can use --datadir flag to enable
// `cfg.WithDatadir` (mode when it on 1 machine with Erigon)
func RemoteServices(ctx context.Context, cfg *httpcfg.HttpCfg, logger log.Logger, rootCancel context.CancelFunc) (
	db kv.TemporalRoDB, eth rpchelper.ApiBackend, txPool txpoolproto.TxpoolClient, mining txpoolproto.MiningClient,
	stateCache kvcache.Cache, blockReader dbservices.FullBlockReader, engine rules.Engine,
	ff *rpchelper.Filters, err error,
) {
	// Before any chain config read, local or by the remote rules engine.
	if eezEnabled {
		eez.Register()
		if cfg.WithDatadir {
			cfg.Dirs = eez.Dirs(cfg.Dirs)
		}
	}
	if !cfg.WithDatadir && cfg.PrivateApiAddr == "" {
		return nil, nil, nil, nil, nil, nil, nil, ff, errors.New("either remote db or local db must be specified")
	}
	creds, err := grpcutil.TLS(cfg.TLSCACert, cfg.TLSCertfile, cfg.TLSKeyFile)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, ff, fmt.Errorf("open tls cert: %w", err)
	}
	conn, err := grpcutil.Connect(creds, cfg.PrivateApiAddr)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, ff, fmt.Errorf("could not connect to execution service privateApi: %w", err)
	}

	remoteBackendClient := remoteproto.NewETHBACKENDClient(conn)
	remoteKvClient := remoteproto.NewKVClient(conn)
	remoteKv, err := remotedb.NewRemote(gointerfaces.VersionFromProto(remotedbserver.KvServiceAPIVersion), logger, remoteKvClient).Open()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, ff, fmt.Errorf("could not connect to remoteKv: %w", err)
	}

	// Configure DB first
	var allSnapshots *blocksnapshots.RoSnapshots
	onNewSnapshot := func() {}
	roTxLimit := int64(cfg.DBReadConcurrency)

	var cc *chain.Config

	if cfg.WithDatadir {
		// Opening all databases in Accede and non-Readonly modes. Here is the motivation:
		// Rpcdaemon must provide 2 features:
		//     0. must not start on empty directory (which means when starting from scratch, erigon must be started first and some files downloaded)
		//     1. ability to start even if Erigon is down (to prevent cascade outage).
		//     2. don't create databases by itself - because it doesn't know right parameters (Erigon may have cli flags: pagesize, etc...)
		// Some databases (consensus, txpool, downloader) are woring in SafeNoSync mode - in this mode
		//    power-off may leave db in recoverable-non-consistent state. Such db can be recovered only if open in non-Readonly mode.
		// Accede mode preventing db-creation:
		//    at first start RpcDaemon may start earlier than Erigon
		//    Accede mode will check db existence (may wait with retries). It's ok to fail in this case - some supervisor will restart us.

		if err := checkDatadirCompatibility(cfg.Dirs); err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, err
		}

		logger.Warn("Opening chain db", "path", cfg.Dirs.Chaindata)
		limiter := semaphore.NewWeighted(roTxLimit)
		rawDB, err := kv2.New(dbcfg.ChainDB, logger).RoTxsLimiter(limiter).Path(cfg.Dirs.Chaindata).Accede(true).Open(ctx)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, err
		}
		if compatErr := checkDbCompatibility(ctx, rawDB, cfg.Dirs); compatErr != nil {
			rawDB.Close()
			return nil, nil, nil, nil, nil, nil, nil, ff, compatErr
		}

		cc, err = readChainConfigFromDB(context.Background(), rawDB)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, err
		}
		if cc == nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, errors.New("chain config not found in db. Need start erigon at least once on this db")
		}
		cfg.Snap.ChainName = cc.ChainName
		// Configure sapshots
		cfg.Sync, err = features.EnableSyncCfg(rawDB, cfg.Sync)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, err
		}

		allSnapshots = blocksnapshots.NewRoSnapshots(cfg.Snap, cfg.Dirs.Snap, logger)
		allSnapshots.DownloadComplete()

		blockReader = freezeblocks.NewBlockReader(allSnapshots)
		txNumsReader := blockReader.TxnumReader()

		erigonDBSettings, err := dbstate.ResolveErigonDBSettings(cfg.Dirs, logger, false)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, nil, err
		}
		agg, err := dbstate.New(cfg.Dirs).Logger(logger).WithErigonDBSettings(erigonDBSettings).Open(ctx)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, fmt.Errorf("create aggregator: %w", err)
		}

		// Built before the snapshot stats below and before onNewSnapshot fires: both
		// resolve txNum to block, which needs a tx pinning a block-files view.
		temporalDB, err := temporal.New(rawDB, agg, allSnapshots)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, nil, err
		}
		db = temporalDB

		logSnapshotStats := func() {
			if err := db.View(context.Background(), func(tx kv.Tx) error {
				aggTx := agg.BeginFilesRo()
				defer aggTx.Close()
				stats.LogStats(aggTx, tx, logger, func(endTxNumMinimax uint64) (uint64, error) {
					histBlockNumProgress, _, err := txNumsReader.FindBlockNum(ctx, tx, endTxNumMinimax)
					return histBlockNumProgress, err
				})
				return nil
			}); err != nil {
				logger.Error("[rpc] log stats", "err", err)
			}
		}

		// To povide good UX - immediatly can read snapshots after RPCDaemon start, even if Erigon is down
		// Erigon does store list of snapshots in db: means RPCDaemon can read this list now, but read by `remoteKvClient.Snapshots` after establish grpc connection

		// TODO - its probably better to use:  <-blockReader.Ready() here - but it depends how
		// this is called at a process level
		allSegmentsDownloadComplete, err := rawdb.AllSegmentsDownloadCompleteFromDB(rawDB)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, nil, err
		}
		if allSegmentsDownloadComplete {
			allSnapshots.OptimisticalyOpenFolder()

			allSnapshots.LogStat("remote")
			_ = temporalDB.OpenStateSnapshots(ctx)

			logSnapshotStats()
		} else {
			logger.Debug("[rpc] download of segments not complete yet. please wait StageSnapshots to finish")
		}

		wg := errgroup.Group{}
		wg.SetLimit(1)
		onNewSnapshot = func() {
			wg.Go(func() error {
				// don't block events processing by network communication
				reopenSnapshots(ctx, cfg.Dirs, allSnapshots, temporalDB, logSnapshotStats, logger, rootCancel)
				return nil
			})
		}
		onNewSnapshot()

		stateCache = kvcache.NewSnapshotBatchCache()
	}
	// If DB can't be configured - used PrivateApiAddr as remote DB
	if db == nil {
		db = remoteKv
	}

	if !cfg.WithDatadir {
		if cfg.StateCache.CacheSize > 0 {
			stateCache = kvcache.New(cfg.StateCache)
		} else {
			stateCache = kvcache.NewSnapshotBatchCache()
		}
		logger.Info("if you run RPCDaemon on same machine with Erigon add --datadir option")
	}

	subscribeToStateChangesLoop(ctx, remoteKvClient, stateCache)

	txpoolConn := conn
	if cfg.TxPoolApiAddr != cfg.PrivateApiAddr {
		txpoolConn, err = grpcutil.Connect(creds, cfg.TxPoolApiAddr)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, fmt.Errorf("could not connect to txpool api: %w", err)
		}
	}

	mining = txpoolproto.NewMiningClient(txpoolConn)
	miningService := rpcservices.NewMiningService(mining)
	txPool = txpoolproto.NewTxpoolClient(txpoolConn)
	txPoolService := rpcservices.NewTxPoolService(txPool)

	if !cfg.WithDatadir {
		blockReader = freezeblocks.NewRemoteBlockReader(remoteBackendClient)
	}

	remoteEth := rpcservices.NewRemoteBackend(remoteBackendClient, db, blockReader)
	blockReader = remoteEth
	eth = remoteEth

	var remoteCE *remoteRulesEngine

	if cfg.WithDatadir {
		l2Engine, err := rulesconfig.NewL2RulesEngine(ctx, cc, logger)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, nil, ff, err
		}
		switch {
		case l2Engine != nil:
			engine = l2Engine
		case cc != nil && cc.Aura != nil:
			consensusDB, err := kv2.New(dbcfg.ConsensusDB, logger).Path(filepath.Join(cfg.DataDir, "aura")).Accede(true).Open(ctx)
			if err != nil {
				return nil, nil, nil, nil, nil, nil, nil, ff, err
			}
			engine, err = aura.NewAuRa(cc.Aura, consensusDB)
			if err != nil {
				return nil, nil, nil, nil, nil, nil, nil, ff, err
			}
			if cc.TerminalTotalDifficulty != nil {
				engine = merge.New(engine) // the Merge
			}
		default:
			engine = ethash.NewFaker()
			if cc.TerminalTotalDifficulty != nil {
				engine = merge.New(engine) // the Merge
			}
		}
	} else {
		remoteCE = &remoteRulesEngine{}
		engine = remoteCE
	}

	go func() {
		if !remoteKv.EnsureVersionCompatibility() {
			rootCancel()
		}
		if !remoteEth.EnsureVersionCompatibility() {
			rootCancel()
		}
		if mining != nil && !miningService.EnsureVersionCompatibility() {
			rootCancel()
		}
		if !txPoolService.EnsureVersionCompatibility() {
			rootCancel()
		}
		if _, err := readChainConfigFromDB(context.Background(), remoteKv); err != nil {
			logger.Error("Failed to read remote chain config", "err", err)
			rootCancel()
		}
		if remoteCE != nil {
			if err := remoteCE.init(db, remoteKvClient, logger); err != nil {
				logger.Error("Failed to initialize remote rules engine", "err", err)
				rootCancel()
			}
		}
	}()

	ff = rpchelper.New(ctx, cfg.RpcFiltersConfig, eth, txPool, mining, onNewSnapshot, logger, nil)
	return db, eth, txPool, mining, stateCache, blockReader, engine, ff, err
}

func reopenSnapshots(ctx context.Context, dirs datadir.Dirs, blocks *blocksnapshots.RoSnapshots, state *temporal.DB, logStats func(), logger log.Logger, stop context.CancelFunc) {
	logger.Info("on new snapshots triggered...")
	if err := blocks.OpenFolder(); err != nil {
		logger.Error("[snapshots] reopen", "err", err)
	} else {
		blocks.LogStat("reopen")
	}

	if err := dbstate.CheckSnapshotsCompatibility(dirs); err != nil {
		logger.Error("[snapshots] new state files are incompatible with this rpcdaemon; stopping", "err", err)
		stop()
		return
	}
	if err := state.OpenStateSnapshots(ctx); err != nil {
		logger.Error("[snapshots] reopen", "err", err)
	} else {
		logStats()
	}
}

func StartRpcServer(ctx context.Context, cfg *httpcfg.HttpCfg, rpcAPI []rpc.API, logger log.Logger) error {
	if cfg.Enabled {
		return startRegularRpcServer(ctx, cfg, rpcAPI, logger)
	}

	return nil
}

// StartRpcServerWithJwtAuthentication closes listening once the Engine API listener is bound, or once binding it failed.
func StartRpcServerWithJwtAuthentication(ctx context.Context, cfg *httpcfg.HttpCfg, rpcAPI []rpc.API, listening chan<- struct{}, logger log.Logger) error {
	if len(rpcAPI) == 0 {
		close(listening)
		return nil
	}
	engineInfo, err := startAuthenticatedRpcServer(cfg, rpcAPI, logger)
	close(listening)
	if err != nil {
		return err
	}
	<-ctx.Done()
	logger.Info("Exiting Engine...")
	engineInfo.Srv.Stop()
	if engineInfo.EngineSrv != nil {
		engineInfo.EngineSrv.Stop()
	}
	if engineInfo.EngineListener != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownErr := engineInfo.EngineListener.Shutdown(shutdownCtx)
		logger.Info("Engine HTTP endpoint close", "url", engineInfo.EngineHttpEndpoint, "shutdownErr", shutdownErr)
	}
	return ctx.Err()
}

// NewRpcServer returns a server without APIs, under the limits and the method allow list of cfg.
func NewRpcServer(cfg *httpcfg.HttpCfg, logger log.Logger) (*rpc.Server, error) {
	allowList, err := parseAllowListForRPC(cfg.RpcAllowListFilePath)
	if err != nil {
		return nil, err
	}
	srv := rpc.NewServer(cfg.RpcBatchConcurrency, cfg.TraceRequests, cfg.DebugSingleRequest, cfg.RpcStreamingDisable, logger, cfg.RPCSlowLogThreshold)
	srv.SetAllowList(allowList)
	srv.SetBatchLimit(cfg.BatchLimit)
	srv.SetSubscriptionLimit(cfg.SubscriptionLimit)
	return srv, nil
}

func startRegularRpcServer(ctx context.Context, cfg *httpcfg.HttpCfg, rpcAPI []rpc.API, logger log.Logger) error {
	// register apis and create handler stack
	srv, err := NewRpcServer(cfg, logger)
	if err != nil {
		return err
	}
	defer srv.Stop()

	var defaultAPIList []rpc.API

	for _, api := range rpcAPI {
		if api.Namespace != "engine" {
			defaultAPIList = append(defaultAPIList, api)
		}
	}

	var apiFlags []string
	for _, flag := range cfg.API {
		if flag == "engine" || flag == "testing" {
			continue
		}
		apiFlags = append(apiFlags, flag)
	}
	// testing_ is only present in defaultAPIList when the caller (embedded mode)
	// appended an implementation; re-admit it to the whitelist only then.
	if slices.ContainsFunc(defaultAPIList, func(a rpc.API) bool { return a.Namespace == "testing" }) {
		apiFlags = append(apiFlags, "testing")
	} else if slices.Contains(cfg.API, "testing") {
		logger.Warn("testing_ namespace is not available in standalone rpcdaemon (requires embedded execution service); ignoring")
	}

	if err := node.RegisterApisFromWhitelist(defaultAPIList, apiFlags, srv, false, logger); err != nil {
		return fmt.Errorf("could not start register RPC apis: %w", err)
	}

	info := []any{
		"grpc", cfg.GRPCServerEnabled,
		"http", cfg.HttpServerEnabled,
		"ws", cfg.WebsocketEnabled,
		"rpc.blockrange.limit", cfg.BlockRangeLimit,
		"rpc.logs.maxresults", cfg.GetLogsMaxResults,
		"rpc.logs.querylimit", cfg.LogQueryLimit,
	}

	if cfg.SocketServerEnabled {
		socketUrl, err := url.Parse(cfg.SocketListenUrl)
		if err != nil {
			return fmt.Errorf("malformatted socket url %s: %w", cfg.SocketListenUrl, err)
		}
		tcpListener, err := net.Listen(socketUrl.Scheme, socketUrl.Host+socketUrl.EscapedPath()) //nolint:noctx
		if err != nil {
			return fmt.Errorf("could not start Socket Listener: %w", err)
		}
		defer tcpListener.Close()
		go func() {
			// ServeListener only returns on error, never nil.
			if err := srv.ServeListener(tcpListener); !errors.Is(err, net.ErrClosed) {
				logger.Error("Socket Listener Fatal Error", "err", err)
			}
		}()
		info = append(info, "socket.url", socketUrl)
		logger.Info("Socket Endpoint opened", "url", socketUrl)
	}

	rpcConcurrencyLimit := cfg.RpcConcurrencyLimit()
	if rpcConcurrencyLimit == 0 {
		logger.Info("RPC admission control disabled (unlimited concurrent requests)")
	} else {
		logger.Info("RPC admission control enabled", "max_concurrent_requests", rpcConcurrencyLimit, "db.read.concurrency", cfg.DBReadConcurrency)
	}
	httpHandler := node.NewHTTPHandlerStack(srv, cfg.HttpCORSDomain, cfg.HttpVirtualHost, cfg.HttpCompression, cfg.HttpCompressionLoopback, rpcConcurrencyLimit, true)
	var wsHandler http.Handler
	if cfg.WebsocketEnabled {
		// With a CORS list, NewWSOriginHandler checks origins; the handshake validator only keeps
		// its localhost default for an empty list.
		wsOrigins := cfg.HttpCORSDomain
		if len(wsOrigins) > 0 {
			wsOrigins = []string{"*"}
		}
		wsHandler = node.NewWSConnectionLimiter(int64(cfg.WsMaxConnections),
			node.NewWSOriginHandler(cfg.HttpCORSDomain,
				srv.WebsocketHandler(wsOrigins, nil, cfg.WebsocketCompression, logger)))
	}
	graphQLHandler := newGraphQLHandler(cfg, graphql.CreateHandler(defaultAPIList), rpcConcurrencyLimit)
	apiHandler, err := createHandler(cfg, defaultAPIList, httpHandler, wsHandler, graphQLHandler, nil)
	if err != nil {
		return err
	}

	// Separate Websocket handler if websocket port flag specified
	if cfg.WebsocketEnabled && cfg.WebsocketPort != cfg.HttpPort {
		wsEndpoint := "tcp://" + listenHostPort(cfg.HttpListenAddress, cfg.WebsocketPort)
		wsApiHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isWebsocket(r) {
				wsHandler.ServeHTTP(w, r)
			}
		})
		wsListener, wsAddr, err := node.StartHTTPEndpoint(wsEndpoint, &node.HttpEndpointConfig{Timeouts: cfg.HTTPTimeouts}, wsApiHandler)
		if err != nil {
			return fmt.Errorf("could not start separate Websocket RPC api at port %d: %w", cfg.WebsocketPort, err)
		}
		info = append(info, "websocket.url", wsAddr, "ws.compression", cfg.WebsocketCompression)
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = wsListener.Shutdown(shutdownCtx)
			logger.Info("HTTP endpoint closed", "url", wsAddr)
		}()
	}

	if cfg.HttpServerEnabled {
		httpEndpoint := "tcp://" + listenHostPort(cfg.HttpListenAddress, cfg.HttpPort)
		if cfg.HttpURL != "" {
			httpEndpoint = cfg.HttpURL
		}
		listener, httpAddr, err := node.StartHTTPEndpoint(httpEndpoint, &node.HttpEndpointConfig{
			Timeouts: cfg.HTTPTimeouts,
			Listener: cfg.HttpListener,
		}, apiHandler)
		if err != nil {
			return fmt.Errorf("could not start RPC api: %w", err)
		}
		info = append(info, "http.url", httpAddr, "http.compression", cfg.HttpCompression, "http.compression.loopback", cfg.HttpCompressionLoopback)
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = listener.Shutdown(shutdownCtx)
			logger.Info("HTTP endpoint closed", "url", httpAddr)
		}()
	}
	if cfg.HttpsURL != "" {
		cfg.HttpsServerEnabled = true
	}
	if cfg.HttpsServerEnabled {
		if cfg.HttpsPort == 0 {
			cfg.HttpsPort = cfg.HttpPort + 363
		}
		httpsEndpoint := "tcp://" + listenHostPort(cfg.HttpsListenAddress, cfg.HttpsPort)
		if cfg.HttpsURL != "" {
			httpsEndpoint = cfg.HttpsURL
		}
		listener, httpAddr, err := node.StartHTTPEndpoint(httpsEndpoint, &node.HttpEndpointConfig{
			Timeouts: cfg.HTTPTimeouts,
			HTTPS:    true,
			CertFile: cfg.HttpsCertfile,
			KeyFile:  cfg.HttpsKeyFile,
		}, apiHandler)
		if err != nil {
			return fmt.Errorf("could not start RPC api: %w", err)
		}
		info = append(info, "https.url", httpAddr)
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = listener.Shutdown(shutdownCtx)
			logger.Info("HTTPS endpoint closed", "url", httpAddr)
		}()
	}

	var (
		healthServer *grpcHealth.Server
		grpcServer   *grpc.Server
		grpcListener net.Listener
		grpcEndpoint string
	)
	if cfg.GRPCServerEnabled {
		grpcEndpoint = listenHostPort(cfg.GRPCListenAddress, cfg.GRPCPort)
		if grpcListener, err = net.Listen("tcp", grpcEndpoint); err != nil { //nolint:noctx
			return fmt.Errorf("could not start GRPC listener: %w", err)
		}
		grpcServer = grpc.NewServer()
		if cfg.GRPCHealthCheckEnabled {
			healthServer = grpcHealth.NewServer()
			grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)
		}
		go func() {
			// ErrServerStopped can surface here if GracefulStop/Stop (deferred
			// below) runs before this goroutine gets scheduled into Serve, since
			// both check/clear the same listener state under one mutex; that is
			// an ordinary shutdown race, not a listener failure.
			if err := grpcServer.Serve(grpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				logger.Error("GRPC Server Fatal Error", "err", err)
			}
		}()
		info = append(info, "grpc.port", cfg.GRPCPort)

		defer func() {
			if cfg.GRPCServerEnabled {
				if cfg.GRPCHealthCheckEnabled {
					healthServer.Shutdown()
				}
				grpcServer.GracefulStop()
				_ = grpcListener.Close()
				logger.Info("GRPC endpoint closed", "url", grpcEndpoint)
			}
		}()
	}

	logger.Info("[rpc] endpoint opened", info...)
	<-ctx.Done()
	logger.Info("[rpc] Exiting...")
	return nil
}

type engineInfo struct {
	Srv                *rpc.Server
	EngineSrv          *rpc.Server
	EngineListener     *http.Server
	EngineHttpEndpoint string
}

func startAuthenticatedRpcServer(cfg *httpcfg.HttpCfg, rpcAPI []rpc.API, logger log.Logger) (*engineInfo, error) {
	srv := rpc.NewServer(cfg.RpcBatchConcurrency, cfg.TraceRequests, cfg.DebugSingleRequest, cfg.RpcStreamingDisable, logger, cfg.RPCSlowLogThreshold)

	engineListener, engineSrv, engineHttpEndpoint, err := createEngineListener(cfg, rpcAPI, logger)
	if err != nil {
		return nil, fmt.Errorf("could not start RPC api for engine: %w", err)
	}
	return &engineInfo{Srv: srv, EngineSrv: engineSrv, EngineListener: engineListener, EngineHttpEndpoint: engineHttpEndpoint}, nil
}

// isWebsocket checks the header of a http request for a websocket upgrade request.
func isWebsocket(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket") &&
		strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade")
}

// ObtainJWTSecret loads the jwt-secret, either from the provided config,
// or from the default location. If neither of those are present, it generates
// a new secret and stores to the default location.
func ObtainJWTSecret(cfg *httpcfg.HttpCfg, logger log.Logger) ([]byte, error) {
	// try reading from file
	logger.Info("Reading JWT secret", "path", cfg.JWTSecretPath)
	// If we run the rpcdaemon and datadir is not specified we just use jwt.hex in current directory.
	if len(cfg.JWTSecretPath) == 0 {
		cfg.JWTSecretPath = "jwt.hex"
	}
	if data, err := os.ReadFile(cfg.JWTSecretPath); err == nil {
		jwtSecret := common.FromHex(strings.TrimSpace(string(data)))
		if len(jwtSecret) == 32 {
			return jwtSecret, nil
		}
		logger.Error("Invalid JWT secret", "path", cfg.JWTSecretPath, "length", len(jwtSecret))
		return nil, errors.New("invalid JWT secret")
	}
	// Need to generate one
	jwtSecret := make([]byte, 32)
	rand.Read(jwtSecret)

	if err := os.WriteFile(cfg.JWTSecretPath, []byte(hexutil.Encode(jwtSecret)), 0o600); err != nil {
		return nil, err
	}
	logger.Info("Generated JWT secret", "path", cfg.JWTSecretPath)
	return jwtSecret, nil
}

func newGraphQLHandler(cfg *httpcfg.HttpCfg, graphQLSrv http.Handler, rpcConcurrencyLimit int64) http.Handler {
	return node.NewHTTPHandlerStack(graphQLSrv, cfg.HttpCORSDomain, cfg.HttpVirtualHost, false, false, rpcConcurrencyLimit, true)
}

func createHandler(cfg *httpcfg.HttpCfg, apiList []rpc.API, httpHandler http.Handler, wsHandler http.Handler, graphQLHandler http.Handler, jwtSecret []byte) (http.Handler, error) {
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cfg.GraphQLEnabled && graphQLHandler != nil && graphql.ProcessGraphQLcheckIfNeeded(graphQLHandler, w, r) {
			return
		}

		if cfg.WebsocketEnabled && wsHandler != nil && isWebsocket(r) {
			wsHandler.ServeHTTP(w, r)
			return
		}

		if jwtSecret != nil && AuthenticatedEngineRESTHandler != nil && strings.HasPrefix(r.URL.Path, "/engine/") {
			if err := rpc.ValidateJWT(r, jwtSecret); err != nil {
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusForbidden)
				problem := struct {
					Type   string `json:"type"`
					Detail string `json:"detail"`
				}{Type: "/engine-api/errors/authentication-error", Detail: err.Error()}
				if err := json.NewEncoder(w).Encode(problem); err != nil {
					log.Debug("[SSZ-REST] failed to write authentication problem response", "err", err)
				}
				return
			}
			AuthenticatedEngineRESTHandler.ServeHTTP(w, r)
			return
		}

		if jwtSecret != nil && !rpc.CheckJwtSecret(w, r, jwtSecret) {
			return
		}

		if health.ProcessHealthcheckIfNeeded(w, r, apiList) {
			return
		}
		httpHandler.ServeHTTP(w, r)
	})

	return handler, nil
}

// AuthenticatedEngineRESTHandler is installed by the in-process Engine API
// server and is invoked only after the same JWT check as authenticated JSON-RPC.
var AuthenticatedEngineRESTHandler http.Handler

// listenHostPort accepts IPv6 hosts with or without brackets.
func listenHostPort(host string, port int) string {
	if len(host) > 2 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

// engineBodyLimit is above the user RPC limit: a newPayload carries the block access list,
// which can outgrow it.
const engineBodyLimit = int64(128 * datasize.MB)

func createEngineListener(cfg *httpcfg.HttpCfg, engineApi []rpc.API, logger log.Logger) (*http.Server, *rpc.Server, string, error) {
	engineHttpEndpoint := "tcp://" + listenHostPort(cfg.AuthRpcHTTPListenAddress, cfg.AuthRpcPort)

	engineSrv := rpc.NewServer(cfg.RpcBatchConcurrency, cfg.TraceRequests, cfg.DebugSingleRequest, true, logger, cfg.RPCSlowLogThreshold)
	engineSrv.SetBatchLimit(cfg.BatchLimit)
	engineSrv.SetSubscriptionLimit(cfg.SubscriptionLimit)
	engineSrv.SetBodyLimit(engineBodyLimit)

	if err := node.RegisterApisFromWhitelist(engineApi, nil, engineSrv, true, logger); err != nil {
		return nil, nil, "", fmt.Errorf("could not start register RPC engine api: %w", err)
	}

	jwtSecret, err := ObtainJWTSecret(cfg, logger)
	if err != nil {
		return nil, nil, "", err
	}

	wsHandler := engineSrv.WebsocketHandler([]string{"*"}, jwtSecret, cfg.WebsocketCompression, logger)

	// Engine API (auth) is the CL↔EL protocol — not user RPC. Do not tag with TxPriorityRPC
	// so execution-engine DB operations use blocking Acquire instead of fail-fast TryAcquire.
	// Compression is always off here: engine responses (getBlobs, getPayload) are multi-MB and
	// latency-critical, and gzip costs far more time than the transfer it saves.
	engineHttpHandler := node.NewHTTPHandlerStack(engineSrv, nil /* authCors */, cfg.AuthRpcVirtualHost, false /* compression */, false, 0, false)

	engineApiHandler, err := createHandler(cfg, engineApi, engineHttpHandler, wsHandler, nil, jwtSecret)
	if err != nil {
		return nil, nil, "", err
	}

	engineListener, engineAddr, err := node.StartHTTPEndpoint(engineHttpEndpoint, &node.HttpEndpointConfig{
		Timeouts:              cfg.AuthRpcTimeouts,
		Listener:              cfg.AuthRpcListener,
		AllowUnencryptedHTTP2: true,
	}, engineApiHandler)
	if err != nil {
		return nil, nil, "", fmt.Errorf("could not start RPC api: %w", err)
	}

	engineInfo := []any{"url", engineAddr}
	logger.Info("HTTP endpoint opened for Engine API", engineInfo...)

	return engineListener, engineSrv, engineAddr.String(), nil
}

var errRemoteRulesEngineNotReady = errors.New("remote rules engine not ready")

type remoteRulesEngine struct {
	engine rules.Engine
}

var _ rules.Engine = (*remoteRulesEngine)(nil)

func (e *remoteRulesEngine) HasEngine() bool {
	return e.engine != nil
}

func (e *remoteRulesEngine) Engine() rules.EngineReader {
	return e.engine
}

func (e *remoteRulesEngine) validateEngineReady() error {
	if !e.HasEngine() {
		return errRemoteRulesEngineNotReady
	}

	return nil
}

// init - reasoning behind init is that we would like to initialise the remote rules engine either post rpcdaemon
// service startup or in a background goroutine, so that we do not depend on the liveness of other services when
// starting up rpcdaemon and do not block startup (avoiding "cascade outage" scenario). In this case the DB dependency
// can be a remote DB service running on another machine.
func (e *remoteRulesEngine) init(db kv.RoDB, remoteKV remoteproto.KVClient, logger log.Logger) error {
	cc, err := readChainConfigFromDB(context.Background(), db)
	if err != nil {
		return err
	}

	l2Engine, err := rulesconfig.NewL2RulesEngine(context.Background(), cc, logger)
	if err != nil {
		return err
	}
	if l2Engine != nil {
		e.engine = l2Engine
		return nil
	}

	// TODO(yperbasis): try to unify with CreateRulesEngine
	var eng rules.Engine
	switch {
	case cc.Aura != nil:
		auraKv, err := remotedb.NewRemote(gointerfaces.VersionFromProto(remotedbserver.KvServiceAPIVersion), logger, remoteKV).
			WithBucketsConfig(kv.AuRaTablesCfg).
			Open()
		if err != nil {
			return err
		}

		eng, err = aura.NewRo(cc.Aura, auraKv)
		if err != nil {
			return err
		}
	default:
		eng = ethash.NewFaker()
	}

	if cc.TerminalTotalDifficulty == nil {
		e.engine = eng
	} else {
		e.engine = merge.New(eng)
	}
	return nil
}

func (e *remoteRulesEngine) Author(header *types.Header) (accounts.Address, error) {
	if err := e.validateEngineReady(); err != nil {
		return accounts.NilAddress, err
	}

	return e.engine.Author(header)
}

func (e *remoteRulesEngine) IsServiceTransaction(sender accounts.Address, syscall rules.SystemCall) bool {
	if err := e.validateEngineReady(); err != nil {
		panic(err)
	}

	return e.engine.IsServiceTransaction(sender, syscall)
}

func (e *remoteRulesEngine) Type() chain.RulesName {
	if err := e.validateEngineReady(); err != nil {
		panic(err)
	}

	return e.engine.Type()
}

func (e *remoteRulesEngine) CalculateRewards(config *chain.Config, header *types.Header, uncles []*types.Header, syscall rules.SystemCall) ([]rules.Reward, error) {
	if err := e.validateEngineReady(); err != nil {
		return nil, err
	}

	return e.engine.CalculateRewards(config, header, uncles, syscall)
}

func (e *remoteRulesEngine) Close() error {
	if err := e.validateEngineReady(); err != nil {
		return err
	}

	return e.engine.Close()
}

func (e *remoteRulesEngine) Initialize(config *chain.Config, chain rules.ChainHeaderReader, header *types.Header, state *state.TransactionState, syscall rules.SysCallCustom, logger log.Logger, tracer *tracing.Hooks) error {
	if err := e.validateEngineReady(); err != nil {
		return err
	}
	return e.engine.Initialize(config, chain, header, state, syscall, logger, tracer)
}

func (e *remoteRulesEngine) GetTransferFunc() evmtypes.TransferFunc {
	if err := e.validateEngineReady(); err != nil {
		panic(err)
	}

	return e.engine.GetTransferFunc()
}

func (e *remoteRulesEngine) GetPostApplyMessageFunc() evmtypes.PostApplyMessageFunc {
	if err := e.validateEngineReady(); err != nil {
		panic(err)
	}

	return e.engine.GetPostApplyMessageFunc()
}

func (e *remoteRulesEngine) ValidateBlockPostExecution(chainConfig *chain.Config, header *types.Header,
	gasUsed, blobGasUsed uint64, checkReceipts, checkBloom bool,
	receipts types.Receipts, txns types.Transactions, logger log.Logger,
) error {
	if err := e.validateEngineReady(); err != nil {
		return err
	}
	return e.engine.ValidateBlockPostExecution(chainConfig, header, gasUsed, blobGasUsed, checkReceipts, checkBloom, receipts, txns, logger)
}

func (e *remoteRulesEngine) VerifyHeader(_ rules.ChainHeaderReader, _ *types.Header, _ bool) error {
	panic("remoteRulesEngine.VerifyHeader not supported")
}

func (e *remoteRulesEngine) VerifyUncles(_ rules.ChainReader, _ *types.Header, _ []*types.Header) error {
	panic("remoteRulesEngine.VerifyUncles not supported")
}

func (e *remoteRulesEngine) Prepare(_ rules.ChainHeaderReader, _ *types.Header) error {
	panic("remoteRulesEngine.Prepare not supported")
}

func (e *remoteRulesEngine) Finalize(config *chain.Config, header *types.Header, state *state.TransactionState, uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal, chain rules.ChainReader, syscall rules.SystemCall, skipReceiptsEval bool, logger log.Logger) (types.FlatRequests, error) {
	if err := e.validateEngineReady(); err != nil {
		return nil, err
	}
	return e.engine.Finalize(config, header, state, uncles, receipts, withdrawals, chain, syscall, skipReceiptsEval, logger)
}

func (e *remoteRulesEngine) FinalizeAndAssemble(_ *chain.Config, _ *types.Header, _ *state.TransactionState, _ types.Transactions, _ []*types.Header, _ types.Receipts, _ []*types.Withdrawal, _ rules.ChainReader, _ rules.SystemCall, _ rules.Call, _ log.Logger) (*types.Block, types.FlatRequests, error) {
	panic("remoteRulesEngine.FinalizeAndAssemble not supported")
}

func (e *remoteRulesEngine) Seal(_ rules.ChainHeaderReader, _ *types.BlockWithReceipts, _ chan<- *types.BlockWithReceipts, _ <-chan struct{}) error {
	panic("remoteRulesEngine.Seal not supported")
}

func (e *remoteRulesEngine) SealHash(_ *types.Header) common.Hash {
	panic("remoteRulesEngine.SealHash not supported")
}

func (e *remoteRulesEngine) CalcDifficulty(_ rules.ChainHeaderReader, _ uint64, _ uint64, _ uint256.Int, _ uint64, _ common.Hash, _ common.Hash, _ uint64) uint256.Int {
	panic("remoteRulesEngine.CalcDifficulty not supported")
}

func (e *remoteRulesEngine) APIs(_ rules.ChainHeaderReader) []rpc.API {
	panic("remoteRulesEngine.APIs not supported")
}

func (e *remoteRulesEngine) TxDependencies(header *types.Header) [][]int {
	panic("remoteRulesEngine.TxDependencies not supported")
}

func readChainConfigFromDB(ctx context.Context, db kv.RoDB) (*chain.Config, error) {
	var cc *chain.Config
	if err := db.View(ctx, func(tx kv.Tx) error {
		genesisHash, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		cc, err = rawdb.ReadChainConfig(tx, genesisHash)
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if cc == nil {
		return nil, errors.New("chain config not found in db")
	}
	return cc, nil
}

// addGasPriceOracleFlags registers --gpo.blocks and --gpo.percentile, the
// settings eth_gasPrice and eth_maxPriorityFeePerGas sample with.
func addGasPriceOracleFlags(fs *pflag.FlagSet, cfg *httpcfg.HttpCfg) {
	gpo := ethconfig.Defaults.GPO
	cfg.GasPriceOracle = &gpo
	fs.IntVar(&gpo.Blocks, utils.GpoBlocksFlag.Name, gpo.Blocks, utils.GpoBlocksFlag.Usage)
	fs.IntVar(&gpo.Percentile, utils.GpoPercentileFlag.Name, gpo.Percentile, utils.GpoPercentileFlag.Usage)
}
