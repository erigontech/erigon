// Copyright 2014 The go-ethereum Authors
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

// Package eth implements the Ethereum protocol.
package eth

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/mdbx-go/mdbx"
	"github.com/holiman/uint256"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	executionclient "github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/validator/devvalidator"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	rpcdaemoncli "github.com/erigontech/erigon/cmd/rpcdaemon/cli"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/disk"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/diagnostics/mem"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainidentity "github.com/erigontech/erigon/execution/chain/identity"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node"
	sentrycomp "github.com/erigontech/erigon/node/components/sentry"
	storagecomp "github.com/erigontech/erigon/node/components/storage"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/ethstats"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/node/nodebuilder"
	privateapi2 "github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/node/rulesconfig"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
	"github.com/erigontech/erigon/p2p/sentry/sentry_multi_client"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/contracts"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/mcp"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider"
	"github.com/erigontech/erigon/txnprovider/shutter"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

// Ethereum implements the Ethereum full node service.
type Ethereum struct {
	config *ethconfig.Config

	// DB interfaces
	chainDB    kv.TemporalRwDB
	privateAPI *grpc.Server

	engine rules.Engine

	etherbase common.Address

	networkID uint64

	lock         sync.RWMutex // Protects the variadic fields (e.g. gas price and etherbase)
	chainConfig  *chain.Config
	apiList      []rpc.API
	genesisBlock *types.Block
	genesisHash  common.Hash

	execModule *execmodule.ExecModule

	ethBackendRPC       *privateapi2.EthBackendServer
	ethRpcClient        rpchelper.ApiBackend
	engineBackendRPC    *engineapi.EngineServer
	miningRPC           *privateapi2.MiningServer
	miningRpcClient     txpoolproto.MiningClient
	stateDiffClient     *direct.StateDiffClientDirect
	rpcFilters          *rpchelper.Filters
	rpcDaemonStateCache kvcache.Cache
	mcpRPC              *mcp.ErigonMCPServer

	sealCancel          chan struct{}
	pendingBlocks       chan *types.Block
	minedBlocks         chan *types.Block
	minedBlockObservers *event.Observers[*types.Block]

	sentryCtx    context.Context
	sentryCancel context.CancelFunc
	// sentryProvider owns the full P2P stack: sentry servers, multi-sentry
	// client, status-data provider, and the execution-P2P layer. Read
	// directly via sentryProvider.{Servers, Client, StatusDataProvider,
	// ExecutionP2P*} rather than via cached fields on Ethereum.
	sentryProvider *sentrycomp.Provider

	stagedSync         *stagedsync.Sync
	pipelineStagedSync *stagedsync.Sync
	syncStages         []*stagedsync.Stage
	syncUnwindOrder    stagedsync.UnwindOrder
	syncPruneOrder     stagedsync.PruneOrder

	downloaderClient dbservices.DownloaderClient
	caplinMu         sync.Mutex
	caplinErr        chan error

	notifications *shards.Notifications

	unsubscribeEthstat      func()
	unsubscribeWitnessCache func()

	txPool                    *txpool.TxPool
	txPoolGrpcServer          txpoolproto.TxpoolServer
	txPoolRpcClient           txpoolproto.TxpoolClient
	shutterPool               *shutter.Pool
	blockBuilderNotifyNewTxns chan struct{}
	components                *nodebuilder.Builder

	blockSnapshots *blocksnapshots.RoSnapshots
	blockReader    dbservices.FullBlockReader
	blockWriter    *blockio.BlockWriter
	kvRPC          *remotedbserver.KvServer
	logger         log.Logger

	sentinel sentinelproto.SentinelClient

	stopNode       func() error
	bgComponentsEg errgroup.Group
	readAheader    *exec.BlockReadAheader
	kzgWarmupDone  chan struct{}
}

func checkAndSetCommitmentHistoryFlag(tx kv.RwTx, dirs datadir.Dirs, cfg *ethconfig.Config) error {
	isCommitmentHistoryEnabled, ok, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
	if err != nil {
		return err
	}
	if !ok {
		if !cfg.KeepExecutionProofs {
			if err := rawdb.WriteDBCommitmentHistoryEnabled(tx, cfg.KeepExecutionProofs); err != nil {
				return err
			}
			return nil
		}
		// we need to make sure we do not run from an old version so check amount of keys in kv.AccountDomain
		c, err := tx.Count(kv.TblAccountVals)
		if err != nil {
			return fmt.Errorf("failed to count keys in kv.AccountDomain: %w", err)
		}
		if c > 0 {
			return fmt.Errorf("commitment history is not enabled in the database. restart erigon after deleting the chaindata folder: %s", dirs.Chaindata)
		}

		if err := rawdb.WriteDBCommitmentHistoryEnabled(tx, cfg.KeepExecutionProofs); err != nil {
			return err
		}
		return nil
	}
	if cfg.KeepExecutionProofs != isCommitmentHistoryEnabled {
		distanceHint := ""
		if !isCommitmentHistoryEnabled {
			distanceHint = " and without --prune.commitment-history.distance"
		}
		return fmt.Errorf(
			"flag '--prune.include-commitment-history' mismatch: db: %v; config: %v. restart Erigon with --prune.include-commitment-history=%v%s or delete the chaindata folder: %s",
			isCommitmentHistoryEnabled, cfg.KeepExecutionProofs, isCommitmentHistoryEnabled, distanceHint, dirs.Chaindata,
		)
	}
	if err := rawdb.WriteDBCommitmentHistoryEnabled(tx, cfg.KeepExecutionProofs); err != nil {
		return err
	}
	return nil
}

type CaplinConfigError struct{ error }

func (e CaplinConfigError) Unwrap() error { return e.error }

type newOptions struct {
	stateTransitionObserver execmodule.StateTransitionObserver
	rpcStateCacheDecorator  func(kvcache.Cache) kvcache.Cache
}

// NewOption configures Ethereum construction without adding runtime settings.
type NewOption func(*newOptions)

// WithStateTransitionObserver enables deterministic execution lifecycle hooks
// for integration tests.
func WithStateTransitionObserver(observer execmodule.StateTransitionObserver) NewOption {
	return func(options *newOptions) {
		options.stateTransitionObserver = observer
	}
}

// WithRPCStateCacheDecorator wraps the embedded RPC state cache during construction.
func WithRPCStateCacheDecorator(decorator func(kvcache.Cache) kvcache.Cache) NewOption {
	return func(options *newOptions) {
		options.rpcStateCacheDecorator = decorator
	}
}

// New creates a new Ethereum object (including the
// initialisation of the common Ethereum object)
func New(
	ctx context.Context,
	stack *node.Node,
	config *ethconfig.Config,
	downloaderCfg *downloadercfg.Cfg,
	logger log.Logger,
	tracer *tracers.Tracer,
	opts ...NewOption,
) (*Ethereum, error) {
	caplinConfig := config.CaplinConfig
	var devnetBeacon *clparams.BeaconChainConfig
	if config.InternalCL && caplinConfig.IsDevnet() {
		var err error
		devnetBeacon, _, err = caplinConfig.LoadDevnetConfig()
		if err != nil {
			return nil, CaplinConfigError{err}
		}
	}

	options := newOptions{}
	for _, opt := range opts {
		opt(&options)
	}
	dirs := stack.Config().Dirs
	if err := antiquary.CheckPrivateMarker(dirs, config.CaplinConfig); err != nil {
		return nil, CaplinConfigError{err}
	}

	var kzgWarmupDone chan struct{}
	if config.WarmupKzgCtxOnInit {
		kzgWarmupDone = make(chan struct{})
		go func() {
			defer close(kzgWarmupDone)
			t := time.Now()
			kzg.InitKZGCtx()
			logger.Info("KZG crypto context ready", "took", time.Since(t))
		}()
	}

	tmpdir := dirs.Tmp
	if err := RemoveContents(tmpdir); err != nil { // clean it on startup
		return nil, fmt.Errorf("clean tmp dir: %s, %w", tmpdir, err)
	}

	// Assemble the Ethereum object
	stack.Config().ExecWorkerCount = config.Sync.ExecWorkerCount
	rawChainDB, err := node.OpenDatabase(ctx, stack.Config(), dbcfg.ChainDB, "", false, logger)
	if err != nil {
		if errors.Is(err, mdbx.Invalid) || errors.Is(err, mdbx.Corrupted) {
			return nil, unreadableChaindata(err)
		}
		return nil, err
	}
	latestBlockBuiltStore := builder.NewLatestBlockBuiltStore()
	var identity chainidentity.Identity
	var chainConfig *chain.Config
	var genesis *types.Block

	if err := rawChainDB.Update(context.Background(), func(tx kv.RwTx) (err error) {
		identity, err = resolveChainIdentity(tx, config)
		if err != nil {
			return err
		}
		chainConfig, genesis, err = setupGenesisTx(tx, config, identity.Name, dirs, logger)
		if err != nil {
			return err
		}
		if !config.ExplicitNetworkID {
			if identity.Kind == chainidentity.Known {
				spec, err := chainspec.ChainSpecByName(identity.Name)
				if err != nil {
					return err
				}
				config.NetworkID = spec.NetworkIDOrChainID()
			} else if id := chainConfig.ChainID; id != nil && id.IsUint64() && !id.IsZero() {
				config.NetworkID = id.Uint64()
			} else {
				logger.Warn("Custom chain ID cannot be used as a network ID, set --networkid to override", "networkid", config.NetworkID)
			}
		}

		var notChanged bool

		inConfig := config.PersistReceiptsCacheV2
		notChanged, config.PersistReceiptsCacheV2, err = kvcfg.PersistReceipts.EnsureNotChanged(tx, inConfig)
		if err != nil {
			return err
		}
		if !notChanged {
			logger.Warn("--prune.include-receipts differs from the value stored in the datadir; using the stored value (changing it requires a fresh datadir)", "inDB", config.PersistReceiptsCacheV2, "inConfig", inConfig)
		}
		if config.PersistReceiptsCacheV2 {
			statecfg.EnableHistoricalRCache()
		}

		if err := checkAndSetCommitmentHistoryFlag(tx, dirs, config); err != nil {
			return err
		}

		if err := rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, caplinConfig.Retention.Sidecars.Slot); err != nil {
			return err
		}

		if config.KeepExecutionProofs {
			statecfg.EnableHistoricalCommitment()
		}

		if err := stages.UpdateMetrics(tx); err != nil {
			return err
		}

		config.Prune, err = prune.EnsureNotChanged(tx, config.Prune)
		if err != nil {
			return err
		}

		// Seed erigondb.toml with the first-start commitment regime (--commitment.plainValues) before SetUpBlockReader reads it.
		_, err = state.ResolveErigonDBSettingsWithRefsDefault(dirs, logger, config.Snapshot.NoDownloader || identity.PublicName() == "", config.CommitmentRefsFirstStart())
		return err
	}); err != nil {
		rawChainDB.Close()
		return nil, err
	}
	notifyBlockchainInit(tracer, chainConfig)

	ctx, ctxCancel := context.WithCancel(context.Background())

	// kv_remote architecture does blocks on stream.Send - means current architecture require unlimited amount of txs to provide good throughput
	backend := &Ethereum{
		sentryCtx:                 ctx,
		sentryCancel:              ctxCancel,
		config:                    config,
		networkID:                 config.NetworkID,
		etherbase:                 config.Builder.Etherbase,
		blockBuilderNotifyNewTxns: make(chan struct{}, 1),
		sealCancel:                make(chan struct{}),
		minedBlocks:               make(chan *types.Block, 1),
		minedBlockObservers:       event.NewObservers[*types.Block](),
		logger:                    logger,
		readAheader:               exec.NewBlockReadAheader(),
		kzgWarmupDone:             kzgWarmupDone,
		stopNode: func() error {
			return stack.Close()
		},
	}

	publicName := identity.PublicName()
	config.Snapshot.ChainName = publicName
	if downloaderCfg != nil {
		downloaderCfg = new(*downloaderCfg)
		downloaderCfg.ChainName = publicName
	}
	if _, _, networkID, err := clparams.GetConfigsByNetworkName(publicName); err == nil {
		config.CaplinConfig.NetworkId = networkID
	} else if identity.Kind != chainidentity.Custom || !config.CaplinConfig.IsDevnet() {
		config.CaplinConfig.NetworkId = clparams.CustomNetwork
	}
	config.InternalCL = config.InternalCL && (clparams.EmbeddedSupported(uint64(config.CaplinConfig.NetworkId)) || config.CaplinConfig.IsDevnet())
	if downloaderCfg != nil && publicName != "" && downloaderCfg.WebSeedUrls == nil {
		webseeds, _ := snapcfg.Webseeds(ctx, publicName)
		if err := downloaderCfg.SetWebseeds(webseeds); err != nil {
			ctxCancel()
			rawChainDB.Close()
			return nil, fmt.Errorf("parse webseed for chain %q: %w", publicName, err)
		}
	}
	backend.chainConfig = chainConfig
	backend.genesisBlock = genesis
	backend.genesisHash = genesis.Hash()

	setDefaultMinerGasLimit(config, chainConfig)

	logger.Info("Initialised chain configuration", "config", chainConfig, "genesis", genesis.Hash())
	if dbg.OnlyCreateDB {
		logger.Info("done")
		os.Exit(1)
	}

	segmentsBuildLimiter := semaphore.NewWeighted(int64(dbg.BuildSnapshotAllowance))

	// Check if we have an already initialized chain and fall back to
	// that if so. Otherwise we need to generate a new genesis spec.
	blockReader, blockWriter, allSnapshots, temporalDb, err := SetUpBlockReader(ctx, rawChainDB, config.Dirs, config, logger, segmentsBuildLimiter)
	if err != nil {
		return nil, err
	}
	backend.blockSnapshots, backend.blockReader, backend.blockWriter = allSnapshots, blockReader, blockWriter
	backend.chainDB = temporalDb

	// Initialize extracted components.
	//
	// Downloader is initialized here; OnFilesChange file-change callbacks
	// are registered inside storage.Provider.Initialize (see BuildStorage
	// call further below), not in backend.go.
	backend.components = nodebuilder.New()
	if err := backend.components.BuildDownloader(ctx, downloaderCfg, config.Snapshot, config.Dirs, logger, stack.Config().DebugMux); err != nil {
		return nil, err
	}
	backend.downloaderClient = backend.components.Downloader.Client

	// KV RPC + Notifications stay in backend.go — Notifications is an
	// execution-layer concern that will move to the execution component.
	kvRPC := remotedbserver.NewKvServer(ctx, temporalDb, allSnapshots, temporalDb.Debug(), logger)
	backend.notifications = shards.NewNotifications(kvRPC)
	dispatcher := execmodule.NewDispatcher(chainConfig, blockReader, backend.notifications.Events, backend.notifications.StateChangesConsumer, nil, logger)
	kvRPC.SetStateChangesSnapshot(func(ctx context.Context) (*remoteproto.StateChangeBatch, error) {
		return dispatcher.StateChangesSnapshot(ctx, temporalDb)
	})
	backend.kvRPC = kvRPC

	// Storage component: owns DB references, file-change callbacks, block retire.
	if err := backend.components.BuildStorage(storagecomp.Deps{
		Ctx:                  ctx,
		ChainDB:              temporalDb,
		BlockReader:          blockReader,
		BlockWriter:          blockWriter,
		AllSnapshots:         allSnapshots,
		ChainConfig:          chainConfig,
		Genesis:              genesis,
		Config:               config,
		DBEventNotifier:      backend.notifications.Events,
		DownloaderClient:     backend.downloaderClient,
		SegmentsBuildLimiter: segmentsBuildLimiter,
		Logger:               logger,
	}); err != nil {
		return nil, err
	}

	discoveryChain := publicName
	if _, known := chainspec.NetworkNameByID[config.NetworkID]; config.ExplicitNetworkID && !config.ExplicitChain && !known {
		discoveryChain = ""
	}
	p2pConfig := stack.Config().P2P
	if p2pConfig.StaticNodes == nil {
		p2pConfig.StaticNodes, err = enode.ParseNodesFromURLs(chainspec.StaticPeerURLsOfChain(discoveryChain))
		if err != nil {
			ctxCancel()
			rawChainDB.Close()
			return nil, fmt.Errorf("parse static peers: %w", err)
		}
	}

	// Sentry component: owns the P2P stack (servers, direct sentry clients, or
	// external gRPC connections per --sentry.api.addr). The Provider's Configure +
	// Initialize replaces the ~80-line if-external-else-local block that used to
	// live here; see node/components/sentry/provider.go.
	backend.sentryProvider = &sentrycomp.Provider{}
	backend.sentryProvider.Configure(sentrycomp.Config{
		SentryCtx:        backend.sentryCtx,
		P2P:              p2pConfig,
		ChainDB:          backend.chainDB,
		ChainConfig:      backend.chainConfig,
		GenesisHash:      backend.genesisHash,
		NetworkID:        backend.networkID,
		Genesis:          genesis,
		BlockReader:      blockReader,
		EthDiscoveryURLs: backend.config.EthDiscoveryURLs,
		ChainName:        discoveryChain,
		NodesDir:         stack.Config().Dirs.Nodes,
		Events:           backend.notifications.Events,
		Logger:           logger,
		Disable:          stack.Config().DisableSentry,
	})
	if err := backend.sentryProvider.Initialize(ctx); err != nil {
		return nil, err
	}

	// Wire chain.toml ENR updater and P2P discovery after sentry servers are created.
	// Only applies in local downloader mode; remote-downloader mode has nil Downloader.
	// Gated behind --snap.p2p-manifest so default syncs stay on the pre-v2 path and
	// avoid the torrent-name collision between a locally-seeded chain.toml and the
	// downloaded chain.toml.torrent in AddTorrentsFromDisk (see #20615).
	if backend.components.Downloader.Downloader != nil && len(backend.sentryProvider.Servers) > 0 && backend.config.Snapshot.P2PManifest {
		dl := backend.components.Downloader.Downloader
		dl.SetENRUpdater(func(ct enr.ChainToml) {
			// Resolve the torrent port at update time rather than capture-time:
			// the torrent client may not be listening yet when the updater
			// closure is built. Only set the "bt" ENR key if we have a valid
			// port in [1..65535]; otherwise peers would dial an unusable port.
			torrentPort := dl.TorrentPort()
			validPort := torrentPort > 0 && torrentPort <= 65535

			for _, srv := range backend.sentryProvider.Servers {
				if p2p := srv.GetP2PServer(); p2p != nil {
					p2p.LocalNode().Set(ct)
					if validPort {
						p2p.LocalNode().Set(enr.BT(torrentPort))
					}
				}
			}
			if !validPort {
				logger.Debug("[chaintoml] skipping bt ENR entry (no valid torrent port yet)", "torrentPort", torrentPort)
			}
		})

		sentryServers := backend.sentryProvider.Servers
		dl.SetNodeSourceFn(func() downloader.NodeSource {
			var sources []downloader.NodeSource
			for _, srv := range sentryServers {
				p2pSrv := srv.GetP2PServer()
				if p2pSrv == nil {
					continue
				}
				dv5 := p2pSrv.DiscV5()
				// Add directly connected devp2p peers FIRST — resolved peers take
				// priority over discv5 routing table entries which may have stale ENRs.
				srv := p2pSrv // capture for closure
				peersFn := func() []*enode.Node {
					peers := srv.Peers()
					nodes := make([]*enode.Node, len(peers))
					for i, p := range peers {
						nodes[i] = p.Node()
					}
					return nodes
				}
				if dv5 != nil {
					sources = append(sources, &downloader.ResolvingPeerNodeSource{
						PeersFn:  peersFn,
						Resolver: dv5,
					})
				} else {
					sources = append(sources, &downloader.PeerNodeSource{
						PeersFn: peersFn,
					})
				}
				// Add discv5 routing table (deduped by CompositeNodeSource).
				if dv5 != nil {
					sources = append(sources, dv5)
				}
			}
			if len(sources) == 0 {
				return nil
			}
			return &downloader.CompositeNodeSource{Sources: sources}
		})

		// Re-publish chain.toml ENR entry after a delay to let P2P servers start.
		// P2P servers start lazily on SetStatus(), so the ENR updater callback
		// needs the P2P server to be running before it can set ENR entries.
		go func() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			if pubErr := dl.PublishLocalChainToml(); pubErr != nil {
				logger.Debug("[chaintoml] no existing chain.toml to re-publish", "err", pubErr)
			} else {
				logger.Info("[chaintoml] re-published existing chain.toml ENR entry")
			}
		}()

		if backend.config.Snapshot.P2PManifest {
			dl.StartChainTomlDiscovery(ctx, backend.config.Snapshot.ChainName)
		}

		// Start torrent peer manager — keeps torrent peers in sync with DevP2P peers.
		dl.StartTorrentPeerManager(ctx)
	}

	// setup periodic logging and prometheus updates
	go mem.LogMemStats(ctx, logger)
	go disk.UpdateDiskStats(ctx, logger)
	go kv.CollectTableSizesPeriodically(ctx, backend.chainDB, dbcfg.ChainDB, logger)

	var currentBlock *types.Block
	if err := backend.chainDB.View(context.Background(), func(tx kv.Tx) error {
		currentBlock, err = blockReader.CurrentBlock(tx)
		return err
	}); err != nil {
		panic(err)
	}

	currentBlockNumber := uint64(0)
	if currentBlock != nil {
		currentBlockNumber = currentBlock.NumberU64()
	}

	logger.Info("Initialising Ethereum protocol", "network", config.NetworkID)
	var rulesConfig any

	switch {
	case chainConfig.Aura != nil:
		rulesConfig = &config.Aura
	default:
		rulesConfig = &config.Ethash
	}

	backend.engine = rulesconfig.CreateRulesEngine(ctx, stack.Config(), chainConfig, rulesConfig, false /* noVerify */, false /* readonly */, logger)

	// ForkValidator is created later, after pipelineStagedSync and PipelineExecutor are ready.

	// StatusDataProvider, sentry multiplexer, and the execution-P2P layer
	// (message listener, peer tracker, publisher) are built inside the
	// sentry Provider's Initialize. Consumers read directly off the Provider.
	statusDataProvider := backend.sentryProvider.StatusDataProvider

	// The BackwardBlockDownloader is an execution-side consumer of the
	// execution-P2P layer, not part of it — it stays in backend.go because
	// its lifetime and tmpdir wiring belong to the execution module.
	var executionFetcher execp2p.Fetcher
	executionFetcher = execp2p.NewFetcher(logger, backend.sentryProvider.ExecutionP2PMessageListener, backend.sentryProvider.ExecutionP2PMessageSender)
	executionFetcher = execp2p.NewPenalizingFetcher(logger, executionFetcher, backend.sentryProvider.ExecutionP2PPeerPenalizer)
	executionFetcher = execp2p.NewTrackingFetcher(executionFetcher, backend.sentryProvider.ExecutionP2PPeerTracker)
	balFetcher := execp2p.NewBALFetcher(
		logger,
		backend.sentryProvider.ExecutionP2PMessageListener,
		backend.sentryProvider.ExecutionP2PMessageSender,
		backend.sentryProvider.ExecutionP2PPeerPenalizer,
		backend.sentryProvider.ExecutionP2PPeerTracker,
	)
	bbd := execp2p.NewBackwardBlockDownloader(logger, executionFetcher, backend.sentryProvider.ExecutionP2PPeerTracker, tmpdir, execp2p.WithBALFetcher(balFetcher, chainConfig), execp2p.WithBlockDownloadConfig(config.Sync.BlockDownload))

	// MultiClient is the late-binding half of the Sentry Provider — it needs
	// construction above.
	if err := backend.sentryProvider.BuildMultiClient(sentrycomp.MultiClientDeps{
		Dirs:        stack.Config().Dirs,
		Engine:      backend.engine,
		LogPeerInfo: stack.Config().SentryLogPeerInfo,
	}); err != nil {
		return nil, err
	}

	var ethashApi *ethash.API
	if casted, ok := backend.engine.(*ethash.Ethash); ok {
		ethashApi = casted.APIs(nil)[1].Service.(*ethash.API)
	}

	backend.miningRPC = privateapi2.NewMiningServer(ctx, backend, ethashApi, logger)
	backend.ethBackendRPC = privateapi2.NewEthBackendServer(
		ctx,
		backend,
		backend.chainDB,
		backend.notifications,
		blockReader,
		logger,
		latestBlockBuiltStore,
		chainConfig,
	)

	backend.stateDiffClient = direct.NewStateDiffClientDirect(backend.kvRPC)

	var txnProvider txnprovider.TxnProvider
	var blobGetter txpool.BlobGetter
	if config.TxPool.Disable {
		backend.txPoolGrpcServer = &txpool.GrpcDisabled{}
	} else {
		sentries := backend.sentryProvider.Client.Sentries()
		blockBuilderNotifyNewTxns := func() {
			select {
			case backend.blockBuilderNotifyNewTxns <- struct{}{}:
			default:
			}
		}
		backend.txPool, backend.txPoolGrpcServer, err = txpool.Assemble(
			ctx,
			config.TxPool,
			backend.chainDB,
			kvcache.NewLatestBatchCache(),
			sentries,
			backend.stateDiffClient,
			blockBuilderNotifyNewTxns,
			logger,
			direct.NewEthBackendClientDirect(backend.ethBackendRPC),
			txpool.WithSenderCache(backend.readAheader.SenderCache()),
		)
		if err != nil {
			return nil, err
		}

		txnProvider = backend.txPool
		blobGetter = backend.txPool
	}

	execmoduleCache := &execmodule.Cache{}
	execmoduleCache.SetPublishedSD(backend.notifications.Events.LatestSD)
	var rpcStateCache kvcache.Cache = execmoduleCache
	if options.rpcStateCacheDecorator != nil {
		rpcStateCache = options.rpcStateCacheDecorator(rpcStateCache)
	}
	httpRpcCfg := stack.Config().Http
	httpRpcCfg.StateCache.LocalCache = rpcStateCache
	ethRpcClient, txPoolRpcClient, miningRpcClient, rpcDaemonStateCache, rpcFilters := rpcdaemoncli.EmbeddedServices(
		ctx,
		backend.chainDB,
		httpRpcCfg.StateCache,
		httpRpcCfg.RpcFiltersConfig,
		blockReader,
		backend.ethBackendRPC,
		backend.txPoolGrpcServer,
		backend.miningRPC,
		backend.stateDiffClient,
		logger,
		backend.notifications.Events,
	)
	backend.ethRpcClient = ethRpcClient
	backend.txPoolRpcClient = txPoolRpcClient
	backend.miningRpcClient = miningRpcClient
	backend.rpcDaemonStateCache = rpcDaemonStateCache
	backend.rpcFilters = rpcFilters

	if config.Shutter.Enabled {
		if config.TxPool.Disable {
			panic("can't enable shutter pool when devp2p txpool is disabled")
		}
		baseApi := jsonrpc.NewBaseApi(
			backend.rpcFilters,
			backend.rpcDaemonStateCache,
			blockReader,
			backend.engine,
			jsonrpc.NewBaseApiConfig(&httpRpcCfg),
		)
		ethApi := jsonrpc.NewEthAPI(
			baseApi,
			backend.chainDB,
			backend.ethRpcClient,
			backend.txPoolRpcClient,
			backend.miningRpcClient,
			jsonrpc.NewEthApiConfig(&httpRpcCfg),
			logger,
		)
		contractBackend := contracts.NewDirectBackend(ethApi)
		baseTxnProvider := backend.txPool
		backend.shutterPool = shutter.NewPool(
			logger,
			config.Shutter,
			backend.chainConfig,
			baseTxnProvider,
			contractBackend,
			backend.stateDiffClient,
			backend.shutterBlockState,
		)
		txnProvider = backend.shutterPool
	}

	blkBuilder := builder.NewBuilder(
		backend.chainDB,
		&config.Builder,
		backend.chainConfig,
		backend.engine,
		backend.blockReader,
		stagedsync.StageExecuteBlocksCfg(
			backend.chainDB,
			config.Prune,
			config.BatchSize,
			chainConfig,
			backend.engine,
			&vm.Config{},
			backend.notifications,
			config.StateStream,
			false, /*badBlockHalt*/
			dirs,
			blockReader,
			config.Genesis,
			config.Sync,
			backend.readAheader,
		),
		backend.notifications.Events,
		&vm.Config{},
		txnProvider,
		backend.sealCancel,
		latestBlockBuiltStore,
		backend.notifications.Events.LatestSD,
		logger,
	)
	backend.pendingBlocks = blkBuilder.PendingBlockCh()

	blockRetire := backend.components.Storage.BlockRetire
	var creds credentials.TransportCredentials
	if stack.Config().PrivateApiAddr != "" {
		if stack.Config().TLSConnection {
			creds, err = grpcutil.TLS(stack.Config().TLSCACert, stack.Config().TLSCertFile, stack.Config().TLSKeyFile)
			if err != nil {
				return nil, err
			}
		}
		backend.privateAPI, err = privateapi2.StartGrpc(
			ctx,
			backend.kvRPC,
			backend.ethBackendRPC,
			backend.txPoolGrpcServer,
			backend.miningRPC,
			stack.Config().PrivateApiAddr,
			stack.Config().PrivateApiRateLimit,
			creds,
			stack.Config().HealthCheck,
			logger,
		)
		if err != nil {
			return nil, fmt.Errorf("private api: %w", err)
		}
	}

	if currentBlock == nil {
		currentBlock = genesis
	}

	go func() {
		defer dbg.LogPanic()
		for {
			select {
			case <-ctx.Done():
				logger.Debug("[mined blocks listener] ctx done")
				return
			case b := <-backend.minedBlocks:
				backend.minedBlockObservers.Notify(b)

				//p2p
				//backend.sentryProvider.Client.BroadcastNewBlock(context.Background(), b, b.Difficulty())
				//rpcdaemon
				if err := backend.miningRPC.BroadcastMinedBlock(b); err != nil {
					logger.Error("txpool rpc mined block broadcast", "err", err)
				}

			case b := <-backend.pendingBlocks:
				if err := backend.miningRPC.BroadcastPendingBlock(b); err != nil {
					logger.Error("txpool rpc pending block broadcast", "err", err)
				}
			}
		}
	}()

	// This adds completed snapshots on disk after sync, so that we don't unnecessarily report
	// incomplete torrents. There's still the issue of having torrents not in the preverified set:
	// snapshots not in that set could cause issues. That's an unsolved issue and probably requires
	// always resetting before resuming/starting a sync.
	var afterSnapshotDownload func(ctx context.Context) error
	if dp := backend.components.Downloader; dp != nil && dp.Downloader != nil {
		afterSnapshotDownload = func(ctx context.Context) (err error) {
			incomplete, err := dp.AddTorrentsFromDisk(ctx)
			if err != nil {
				err = fmt.Errorf("adding torrents from disk: %w", err)
				return
			}
			if incomplete != 0 {
				// Sync just completed, so incomplete snapshots are unexpected. They may be
				// aberrations from torrents not in the preverified set; see comment above.
				backend.logger.Warn("Downloader detected incomplete snapshots after sync", "count", incomplete)
			}
			return
		}
	}

	// One worker set for every config that runs ExecV3 over chainDB, blockReader and engine.
	execWorkers := new(atomic.Pointer[[]*exec.WorkerContext])
	backend.syncStages = stageloop.NewDefaultStages(backend.sentryCtx, backend.chainDB, config, backend.sentryProvider.Client, backend.notifications, backend.downloaderClient,
		blockReader, blockRetire, tracer, afterSnapshotDownload, backend.readAheader, execWorkers)
	backend.syncUnwindOrder = stagedsync.DefaultUnwindOrder
	backend.syncPruneOrder = stagedsync.DefaultPruneOrder

	backend.stagedSync = stagedsync.New(config.Sync, backend.syncStages, backend.syncUnwindOrder, backend.syncPruneOrder, logger, stages.ModeApplyingBlocks)

	pipelineStages := stageloop.NewPipelineStages(ctx, backend.chainDB, config, backend.sentryProvider.Client, backend.notifications, backend.downloaderClient, blockReader, blockRetire, tracer, afterSnapshotDownload, backend.readAheader, execWorkers)
	backend.pipelineStagedSync = stagedsync.New(config.Sync, pipelineStages, stagedsync.PipelineUnwindOrder, stagedsync.PipelinePruneOrder, logger, stages.ModeApplyingBlocks)

	validationNotifications := backend.notifications.ForForkValidation()
	validationSync := stageloop.NewInMemoryExecution(backend.sentryCtx, backend.chainDB, config, backend.sentryProvider.Client,
		validationNotifications, blockReader, blockWriter, logger, backend.readAheader, execWorkers)
	pipelineExecutor := execmodule.NewPipelineExecutor(backend.pipelineStagedSync, backend.chainDB, blockReader, chainConfig, backend.engine, validationSync, validationNotifications, dispatcher, logger)

	hook := stageloop.NewHook(backend.sentryCtx, backend.notifications, backend.stagedSync, backend.chainConfig, backend.logger, dispatcher, backend.sentryProvider.Client.SetStatus, statusDataProvider, backend.sentryProvider.ExecutionP2PPublisher, blockReader)

	accum := &execmodule.Accumulation{
		Accumulator:    backend.notifications.Accumulator,
		RecentReceipts: backend.notifications.RecentReceipts,
	}
	backend.execModule = execmodule.NewExecModule(
		ctx,
		blockReader,
		backend.chainDB,
		pipelineExecutor,
		currentBlockNumber,
		chainConfig,
		blkBuilder.Build,
		blkBuilder.BuildInclusionList,
		hook,
		accum,
		execmoduleCache,
		config.StateCacheBudget,
		logger,
		backend.engine,
		config.Sync,
		config.FcuBackgroundPrune,
		false, /* onlySnapDownloadOnStart */
		backend.readAheader,
		backend.stopNode,
		execmodule.WithStateTransitionObserver(options.stateTransitionObserver),
	)
	backend.execModule.SetPublishedSD(backend.notifications.Events.LatestSD)
	if backend.txPool != nil {
		backend.execModule.SetMempoolWarmup(backend.txPool.WarmupTxns)
	}

	var executionEngine executionclient.ExecutionEngine

	executionEngine, err = executionclient.NewExecutionClientDirect(chainreader.NewChainReaderEth1(chainConfig, backend.execModule, config.FcuTimeout), txPoolRpcClient)
	if err != nil {
		return nil, err
	}

	engineBackendRPC := engineapi.NewEngineServer(
		logger,
		chainConfig,
		backend.execModule,
		engine_block_downloader.NewEngineBlockDownloader(
			ctx,
			logger,
			backend.execModule,
			blockReader,
			backend.chainDB,
			chainConfig,
			config.Sync,
			bbd,
		),
		config.InternalCL && !caplinConfig.EnableEngineAPI, // If the chain supports the engine API, then we should not make the server fail.
		config.InternalCL, // Suppress "no CL" warning when any embedded CL is active.
		config.Builder.EnabledPOS,
		true, /* consuming */
		backend.txPoolRpcClient,
		blobGetter,
		config.FcuTimeout,
		config.MaxReorgDepth,
	)
	backend.engineBackendRPC = engineBackendRPC
	// If we choose not to run a consensus layer, run our embedded.
	if config.InternalCL {
		backend.caplinErr = make(chan error, 1)
		caplinConfig.NetworkId = config.CaplinConfig.NetworkId
		caplinConfig.LoopBlockLimit = uint64(config.LoopBlockLimit)
		if caplinConfig.EnableEngineAPI {
			executionEngine, err = executionclient.NewExecutionClientEngineLocal(
				engineBackendRPC,
				chainreader.NewChainReaderEth1(chainConfig, backend.execModule, config.FcuTimeout),
				txPoolRpcClient,
				nil, // beaconCfg: local mode uses chainRW which returns properly versioned blocks
			)
			if err != nil {
				logger.Error("failed to create execution client", "err", err)
				return nil, err
			}
		}
		go func() {
			eth1Getter := getters.NewExecutionSnapshotReader(ctx, blockReader, backend.chainDB)
			if err := caplin1.RunCaplinService(ctx, executionEngine, caplinConfig, dirs, eth1Getter, backend.downloaderClient, creds, segmentsBuildLimiter); err != nil {
				if !errors.Is(err, context.Canceled) {
					backend.caplinMu.Lock()
					logger.Error("could not start caplin", "err", err)
					if ctx.Err() == nil {
						backend.caplinErr <- err
					}
					backend.caplinMu.Unlock()
				}
			}
			ctxCancel()
		}()
		// Start embedded dev validator if configured.
		if caplinConfig.DevValidatorSeed != "" {
			go func() {
				beaconAddr := caplinConfig.BeaconAPIRouter.Address
				if beaconAddr == "" {
					beaconAddr = "127.0.0.1:5555"
				}
				beaconURL := fmt.Sprintf("http://%s", beaconAddr)
				validatorCount := caplinConfig.DevValidatorCount
				if validatorCount == 0 {
					validatorCount = 64
				}
				svc, err := devvalidator.NewService(beaconURL, caplinConfig.DevValidatorSeed, validatorCount, devnetBeacon, logger)
				if err != nil {
					logger.Error("[dev-validator] failed to create service", "err", err)
					return
				}
				svc.Start(ctx)
			}()
		}
	}

	if !dbg.NoBackgroundMaintenance() {
		// Track the MergeLoop goroutine in bgComponentsEg so that Stop() →
		// bgComponentsEg.Wait() waits for it to exit before chainDB.Close().
		// Without this, there is a data race between the goroutine reading
		// Aggregator fields (in wg.TryAdd) and Close() writing them after
		// wg.Wait() returns.
		backend.bgComponentsEg.Go(func() error {
			if err := temporalDb.Debug().MergeLoop(ctx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("snapshot merge loop error", "err", err)
			}
			return nil
		})
	}

	return backend, nil
}

func (s *Ethereum) Init(stack *node.Node, config *ethconfig.Config) error {
	blockReader := s.blockReader
	ctx := s.sentryCtx
	chainKv := s.chainDB
	emptyBadHash := config.BadBlockHash == common.Hash{}
	if !emptyBadHash {
		if err := chainKv.View(ctx, func(tx kv.Tx) error {
			badBlockHeader, hErr := rawdb.ReadHeaderByHash(tx, config.BadBlockHash)
			if badBlockHeader != nil {
				unwindPoint := badBlockHeader.Number.Uint64() - 1
				if err := s.stagedSync.UnwindTo(unwindPoint, stagedsync.BadBlock(config.BadBlockHash, errors.New("Init unwind")), tx); err != nil {
					return err
				}
			}
			return hErr
		}); err != nil {
			return err
		}
	}

	// start HTTP API
	httpRpcCfg := stack.Config().Http
	if config.Ethstats != "" {
		var headCh chan [][]byte
		headCh, s.unsubscribeEthstat = s.notifications.Events.AddHeaderSubscription()
		if err := ethstats.New(stack, s.sentryProvider.Servers, chainKv, s.blockReader, config.Ethstats, s.networkID, ctx.Done(), headCh, s.txPoolRpcClient); err != nil {
			return err
		}
	}

	var testingEntry *rpc.API
	if slices.Contains(httpRpcCfg.API, "testing") {
		entry := engineapi.NewTestingRPCEntry(s.engineBackendRPC)
		testingEntry = &entry
	}
	// Eager witness cache (embedded RPC only). A datadir built with commitment history
	// recomputes on miss (durable path); a minimal node without it can still serve recent
	// witnesses cache-only when --witness.cache.head-capture is set, building each head from
	// a pinned parent snapshot. Without either, no witness can be built, so the cache stays off.
	enableWitnessCache := httpRpcCfg.WitnessCacheBlocks > 0
	headCaptureMode := false
	if enableWitnessCache {
		var commitmentHistory bool
		if err := chainKv.View(ctx, func(tx kv.Tx) error {
			var rerr error
			commitmentHistory, _, rerr = rawdb.ReadDBCommitmentHistoryEnabled(tx)
			return rerr
		}); err != nil {
			s.logger.Warn("[witness-cache] could not read commitment-history flag; cache disabled", "err", err)
			enableWitnessCache = false
		} else {
			enableWitnessCache, headCaptureMode = jsonrpc.WitnessCacheMode(httpRpcCfg.WitnessCacheBlocks, commitmentHistory, httpRpcCfg.WitnessCacheHeadCapture)
			if !enableWitnessCache {
				s.logger.Warn("[witness-cache] --witness.cache.blocks set but commitment history is disabled and --witness.cache.head-capture is off; cache disabled (restart with --witness.cache.head-capture, or sync a new datadir with --prune.include-commitment-history)")
			}
		}
	}
	witnessCache, witnessBuilder := jsonrpc.NewWitnessCacheBuilderAPI(enableWitnessCache, headCaptureMode, chainKv, s.ethRpcClient, s.rpcFilters, s.rpcDaemonStateCache, blockReader, &httpRpcCfg, s.engine)
	if witnessBuilder != nil {
		var headCh chan [][]byte
		headCh, s.unsubscribeWitnessCache = s.notifications.Events.AddHeaderSubscription()
		s.bgComponentsEg.Go(func() error {
			jsonrpc.RunWitnessCacheBuilder(ctx, witnessBuilder, headCh)
			return nil
		})
		s.logger.Info("[witness-cache] eager witness cache enabled", "blocks", jsonrpc.WitnessCacheCapacity(httpRpcCfg.WitnessCacheBlocks), "headCapture", headCaptureMode)
	}

	s.apiList = jsonrpc.APIList(chainKv, s.ethRpcClient, s.txPoolRpcClient, s.miningRpcClient, s.rpcFilters, s.rpcDaemonStateCache, blockReader, &httpRpcCfg, s.engine, s.logger, testingEntry, witnessCache)

	if config.MCPAddress != "" {
		mcpSrv, err := newMCPRPCServer(s.apiList, &httpRpcCfg, s.logger)
		if err != nil {
			return err
		}
		// RequestAcquire on the in-process connection so BeginRo fails
		// fast (ErrServerOverloaded) instead of blocking MCP handlers when
		// all DB read slots are held; node/rpcstack.go does the same for HTTP.
		mcpClient := rpc.DialInProcWithContext(kv.WithRequestAcquire(ctx), mcpSrv, s.logger)
		s.mcpRPC = mcp.NewErigonMCPServer(mcpClient, config.Dirs.Log, true)
		modules, err := mcpClient.SupportedModules()
		if err != nil {
			return err
		}
		s.mcpRPC.KeepNamespaces(modules)
		s.bgComponentsEg.Go(func() error {
			s.logger.Info("serve MCP on", "addr", config.MCPAddress, "endpoints", "/mcp (streamable HTTP), /sse + /message (SSE)")
			mcpErr := s.mcpRPC.ListenAndServe(ctx, config.MCPAddress)
			mcpClient.Close()
			mcpSrv.Stop()
			if mcpErr != nil && !errors.Is(mcpErr, context.Canceled) {
				s.logger.Error("mcpServer.ListenAndServe", "err", mcpErr)
			}
			return mcpErr
		})
	}

	// Clients take the open RPC port as a sign that the Engine API is ready too.
	engineListening := make(chan struct{})
	s.bgComponentsEg.Go(func() error {
		select {
		case <-engineListening:
		case <-ctx.Done():
			return ctx.Err()
		}
		err := rpcdaemoncli.StartRpcServer(ctx, &httpRpcCfg, s.apiList, s.logger)
		if err != nil && !errors.Is(err, context.Canceled) {
			s.logger.Error("cli.StartRpcServer error", "err", err)
		}
		return err
	})

	s.bgComponentsEg.Go(func() error {
		defer s.logger.Debug("[EngineServer] goroutine terminated")
		err := s.engineBackendRPC.Start(ctx, &httpRpcCfg, s.chainDB, s.blockReader, s.rpcFilters, s.rpcDaemonStateCache, s.engine, s.ethRpcClient, s.miningRpcClient, s.notifications.Events, engineListening)
		if err != nil && !errors.Is(err, context.Canceled) {
			s.logger.Error("[EngineServer] background goroutine failed", "err", err)
		}
		return err
	})

	// Register the backend on the node
	stack.RegisterLifecycle(s)
	return nil
}

func (s *Ethereum) APIs() []rpc.API {
	return s.apiList
}

func (s *Ethereum) StateDiffClient() *direct.StateDiffClientDirect {
	return s.stateDiffClient
}

func (s *Ethereum) Etherbase() (eb common.Address, err error) {
	s.lock.RLock()
	etherbase := s.etherbase
	s.lock.RUnlock()

	if etherbase != (common.Address{}) {
		return etherbase, nil
	}
	return common.Address{}, errors.New("etherbase must be explicitly specified")
}

func (s *Ethereum) IsMining() bool { return false }

func (s *Ethereum) RegisterMinedBlockObserver(callback func(msg *types.Block)) event.UnregisterFunc {
	return s.minedBlockObservers.Register(callback)
}

func (s *Ethereum) shutterBlockState(ctx context.Context) (shutter.BlockState, error) {
	tx, err := s.chainDB.BeginRo(ctx)
	if err != nil {
		return shutter.BlockState{}, err
	}
	defer tx.Rollback()

	blockNum, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return shutter.BlockState{}, err
	}
	state := shutter.BlockState{BlockNum: blockNum}
	state.StateVersionID, err = rawdb.GetStateVersion(tx)
	return state, err
}

func (s *Ethereum) ChainKV() kv.RwDB            { return s.chainDB }
func (s *Ethereum) NetVersion() (uint64, error) { return s.networkID, nil }

func unreadableChaindata(err error) error {
	return fmt.Errorf("cannot read chaindata; remove the chaindata directory and run again with --chain: %w", err)
}

func resolveChainIdentity(tx kv.Tx, config *ethconfig.Config) (chainidentity.Identity, error) {
	osaka, amsterdam := config.OverrideOsakaTime, config.OverrideAmsterdamTime
	if config.GenesisFromFile {
		osaka, amsterdam = nil, nil
	}
	identity, saved, err := genesiswrite.ReadGenesisIdentity(tx, osaka, amsterdam, !config.GenesisFromFile)
	if err != nil {
		return chainidentity.Identity{}, unreadableChaindata(err)
	}
	if saved != nil && !config.GenesisFromFile {
		config.Genesis = saved
	}
	effective := config.Snapshot.ChainName
	if identity.Kind == chainidentity.Empty || config.GenesisFromFile {
		if config.Genesis == nil && !config.GenesisFromFile {
			config.Genesis = chainspec.Mainnet.Genesis()
			effective = chainspec.Mainnet.Name
		}
		genesis := config.Genesis
		if genesis == nil || genesis.Config == nil {
			return chainidentity.Identity{}, types.ErrGenesisNoConfig
		}
		hash, err := genesiswrite.GenesisHashWithOverrides(genesis, config.OverrideOsakaTime, config.OverrideAmsterdamTime)
		if err != nil {
			return chainidentity.Identity{}, err
		}
		if identity.Kind == chainidentity.Empty {
			if !config.GenesisFromFile {
				if named := chainidentity.New(hash, effective); named.Kind == chainidentity.Known {
					return named, nil
				}
			}
			return chainidentity.New(hash, genesis.Config.ChainName), nil
		}
		if hash != identity.Hash {
			return chainidentity.Identity{}, &genesiswrite.GenesisMismatchError{Stored: identity.Hash, New: hash}
		}
	}
	checkName := config.ExplicitChain || (!config.GenesisFromFile && effective != "")
	if checkName && !config.ExplicitChain && identity.Kind == chainidentity.Custom && identity.Name == "" {
		spec, err := chainspec.ChainSpecByName(effective)
		if err != nil {
			return identity, err
		}
		storedConfig, err := rawdb.ReadChainConfig(tx, identity.Hash)
		if err != nil {
			return identity, err
		}
		if storedConfig == nil {
			saved, readErr := rawdb.ReadGenesis(tx)
			if readErr != nil {
				return identity, readErr
			}
			if saved != nil {
				storedConfig = saved.Config
			}
		}
		if storedConfig == nil || storedConfig.ChainID == nil || spec.Config == nil || spec.Config.ChainID == nil || !storedConfig.ChainID.Eq(spec.Config.ChainID) {
			checkName = false
		}
	}
	if checkName {
		identity = identity.WithExplicitName(effective)
	}
	if identity.Kind == chainidentity.Known && checkName && identity.Name != effective {
		return identity, fmt.Errorf("stored chain %q does not match effective chain %q", identity.Name, effective)
	}
	if identity.Kind == chainidentity.Custom && config.ExplicitChain && effective != networkname.Dev {
		return identity, fmt.Errorf("explicit chain %q does not match custom genesis %x", effective, identity.Hash)
	}
	return identity, nil
}

func setupGenesisTx(tx kv.RwTx, config *ethconfig.Config, chainName string, dirs datadir.Dirs, logger log.Logger) (*chain.Config, *types.Block, error) {
	genesisSpec, err := selectGenesis(tx, config)
	if err != nil {
		return nil, nil, err
	}
	chainConfig, genesisBlock, err := genesiswrite.WriteGenesisBlock(tx, genesisSpec, chainName, config.OverrideOsakaTime, config.OverrideAmsterdamTime, config.KeepStoredChainConfig, dirs, logger)
	if errors.Is(err, protocol.ErrNoGenesis) {
		return nil, nil, unreadableChaindata(err)
	}
	if _, ok := errors.AsType[*chain.ConfigCompatError](err); ok {
		// The rejected config is not written, so starting would run this process on a schedule
		// the database contradicts, with no path back to agreement short of a rewind.
		return nil, nil, fmt.Errorf("incompatible chain config: %w", err)
	}
	return chainConfig, genesisBlock, err
}

func notifyBlockchainInit(tracer *tracers.Tracer, chainConfig *chain.Config) {
	if tracer != nil && tracer.Hooks != nil && tracer.Hooks.OnBlockchainInit != nil {
		tracer.Hooks.OnBlockchainInit(chainConfig)
	}
}

// selectGenesis returns an explicit genesis for the writer to validate.
// Otherwise, a stored genesis replaces config.Genesis only if block 0 exists.
// This path returns nil so the writer uses the stored block.
func selectGenesis(tx kv.Tx, config *ethconfig.Config) (*types.Genesis, error) {
	if config.GenesisFromFile {
		return config.Genesis, nil
	}
	storedHash, err := rawdb.ReadCanonicalHash(tx, 0)
	if err != nil {
		return nil, err
	}
	if storedHash == (common.Hash{}) {
		return config.Genesis, nil
	}
	storedGenesis, err := rawdb.ReadGenesis(tx) // fallback to db content
	if err != nil {
		return nil, err
	}
	if storedGenesis != nil {
		config.Genesis = storedGenesis
	}
	return nil, nil
}

func (s *Ethereum) NetPeerCount() (uint64, error) {
	var sentryPc uint64 = 0

	s.logger.Trace("sentry", "peerCount", sentryPc)
	for _, sc := range s.sentryProvider.Client.Sentries() {
		ctx := context.Background()
		reply, err := sc.PeerCount(ctx, &sentryproto.PeerCountRequest{})
		if err != nil {
			s.logger.Warn("sentry", "err", err)
			return 0, nil
		}
		sentryPc += reply.Count
	}

	return sentryPc, nil
}

func (s *Ethereum) NodesInfo(limit int) (*remoteproto.NodesInfoReply, error) {
	sentries := s.sentryProvider.Client.Sentries()
	if limit == 0 || limit > len(sentries) {
		limit = len(sentries)
	}

	// Sentries that share a single p2p.Server return identical NodeInfo
	// (same Node ID, same enode). Dedup by Enode so admin_nodeInfo doesn't
	// list the same node N times. `limit` caps the number of *unique* nodes
	// returned — keep scanning the rest of the sentry list past duplicates
	// so a hybrid setup with both shared-Server and external sentries can
	// still fill the cap.
	seenEnodes := make(map[string]struct{}, limit)
	nodes := make([]*typesproto.NodeInfoReply, 0, limit)
	for _, sc := range sentries {
		if len(nodes) >= limit {
			break
		}

		nodeInfo, err := sc.NodeInfo(context.Background(), nil)
		if err != nil {
			s.logger.Error("sentry nodeInfo", "err", err)
			continue
		}
		if nodeInfo == nil || nodeInfo.Enode == "" {
			continue
		}
		if _, dup := seenEnodes[nodeInfo.Enode]; dup {
			continue
		}
		seenEnodes[nodeInfo.Enode] = struct{}{}

		nodes = append(nodes, nodeInfo)
	}

	nodesInfo := &remoteproto.NodesInfoReply{NodesInfo: nodes}
	slices.SortFunc(nodesInfo.NodesInfo, remoteproto.NodeInfoReplyCmp)

	return nodesInfo, nil
}

func SetUpBlockReader(ctx context.Context, db kv.RwDB, dirs datadir.Dirs, snConfig *ethconfig.Config, logger log.Logger, blockSnapBuildSema *semaphore.Weighted) (*freezeblocks.BlockReader, *blockio.BlockWriter, *blocksnapshots.RoSnapshots, kv.TemporalRwDB, error) {
	allSnapshots := blocksnapshots.NewRoSnapshots(snConfig.Snapshot, dirs.Snap, logger)
	blockReader := freezeblocks.NewBlockReader(allSnapshots)

	_, knownSnapCfg := snapcfg.KnownCfg(snConfig.Snapshot.ChainName)
	createNewSaltFileIfNeeded := snConfig.Snapshot.NoDownloader || snConfig.Snapshot.DisableDownloadE3 || !knownSnapCfg
	if _, err := snaptype.LoadSalt(dirs.Snap, createNewSaltFileIfNeeded, logger); err != nil {
		return nil, nil, nil, nil, err
	}

	tdb, dbIsTemporal := db.(*temporal.DB)

	allSegmentsDownloadComplete, err := rawdb.AllSegmentsDownloadCompleteFromDB(db)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if allSegmentsDownloadComplete {
		allSnapshots.OptimisticalyOpenFolder()
	} else {
		logger.Debug("[rpc] download of segments not complete yet. please wait StageSnapshots to finish")
	}

	var temporalDb kv.TemporalRwDB
	if dbIsTemporal {
		temporalDb = tdb
	} else {
		erigonDBSettings, settingsErr := state.ResolveErigonDBSettingsWithRefsDefault(dirs, logger, snConfig.Snapshot.NoDownloader, snConfig.CommitmentRefsFirstStart())
		if settingsErr != nil {
			return nil, nil, nil, nil, settingsErr
		}
		aggOpts := state.New(dirs).
			Logger(logger).
			SanityOldNaming().
			GenSaltIfNeed(createNewSaltFileIfNeeded).
			WithErigonDBSettings(erigonDBSettings).
			BuildsMissedAccessorsAfterOpen().
			BtIndexInMem() // only the node opens here: integration and other tools pass their own *temporal.DB
		if snConfig.ErigondbDomainStepsInFrozenFile != nil {
			v := *snConfig.ErigondbDomainStepsInFrozenFile
			stepsStr := "Inf"
			if v != config3.UnboundedDomainMerge {
				stepsStr = fmt.Sprintf("%d", v)
			}
			logger.Info("domain merge cap overridden", "steps_in_frozen_file", stepsStr)
			aggOpts = aggOpts.ErigondbDomainStepsInFrozenFile(v)
		}
		agg, openErr := aggOpts.Open(ctx)
		if openErr != nil {
			return nil, nil, nil, nil, openErr
		}
		if err := state.CheckChaindataTrie(ctx, db, dirs); err != nil {
			agg.Close()
			allSnapshots.Close()
			return nil, nil, nil, nil, err
		}
		agg.SetSnapshotBuildSema(blockSnapBuildSema)
		agg.SetProduceMod(snConfig.Snapshot.ProduceE3)
		temporalDb, err = temporal.New(db, agg, allSnapshots)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		if allSegmentsDownloadComplete {
			_ = temporalDb.OpenStateSnapshots(ctx)
			if err := temporalDb.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers(), kv.SkipCoveredAccessors); err != nil { // before RPC serves state
				return nil, nil, nil, nil, err
			}
		}
	}

	blockWriter := blockio.NewBlockWriter()

	return blockReader, blockWriter, allSnapshots, temporalDb, nil
}

func (s *Ethereum) Peers(ctx context.Context) (*remoteproto.PeersReply, error) {
	var reply remoteproto.PeersReply
	for _, sentryClient := range s.sentryProvider.Client.Sentries() {
		peers, err := sentryClient.Peers(ctx, &emptypb.Empty{})
		if err != nil {
			return nil, fmt.Errorf("ethereum backend MultiClient.Peers error: %w", err)
		}
		reply.Peers = append(reply.Peers, peers.Peers...)
	}

	return &reply, nil
}

func (s *Ethereum) AddPeer(ctx context.Context, req *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	for _, sentryClient := range s.sentryProvider.Client.Sentries() {
		_, err := sentryClient.AddPeer(ctx, &sentryproto.AddPeerRequest{Url: req.Url})
		if err != nil {
			return nil, fmt.Errorf("ethereum backend MultiClient.AddPeers error: %w", err)
		}
	}
	return &remoteproto.AddPeerReply{Success: true}, nil
}

func (s *Ethereum) RemovePeer(ctx context.Context, req *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	for _, sentryClient := range s.sentryProvider.Client.Sentries() {
		_, err := sentryClient.RemovePeer(ctx, &sentryproto.RemovePeerRequest{Url: req.Url})
		if err != nil {
			return nil, fmt.Errorf("ethereum backend MultiClient.RemovePeers error: %w", err)
		}
	}
	return &remoteproto.RemovePeerReply{Success: true}, nil
}

func (s *Ethereum) AddTrustedPeer(ctx context.Context, req *remoteproto.AddPeerRequest) (*remoteproto.AddPeerReply, error) {
	for _, sentryClient := range s.sentryProvider.Client.Sentries() {
		_, err := sentryClient.AddTrustedPeer(ctx, &sentryproto.AddPeerRequest{Url: req.Url})
		if err != nil {
			return nil, fmt.Errorf("ethereum backend MultiClient.AddTrustedPeer error: %w", err)
		}
	}
	return &remoteproto.AddPeerReply{Success: true}, nil
}

func (s *Ethereum) RemoveTrustedPeer(ctx context.Context, req *remoteproto.RemovePeerRequest) (*remoteproto.RemovePeerReply, error) {
	for _, sentryClient := range s.sentryProvider.Client.Sentries() {
		_, err := sentryClient.RemoveTrustedPeer(ctx, &sentryproto.RemovePeerRequest{Url: req.Url})
		if err != nil {
			return nil, fmt.Errorf("ethereum backend MultiClient.RemoveTrustedPeer error: %w", err)
		}
	}
	return &remoteproto.RemovePeerReply{Success: true}, nil
}

func (s *Ethereum) SetHead(ctx context.Context, targetBlock uint64) error {
	return s.execModule.SetHead(ctx, targetBlock)
}

// Protocols returns all the currently configured
// network protocols to start.
func (s *Ethereum) Protocols() []p2p.Protocol {
	protocols := make([]p2p.Protocol, 0, len(s.sentryProvider.Servers))
	for i := range s.sentryProvider.Servers {
		protocols = append(protocols, s.sentryProvider.Servers[i].Protocols...)
	}
	return protocols
}

// Start implements node.Lifecycle, starting all internal goroutines needed by the
// Ethereum protocol implementation.
func (s *Ethereum) Start() error {
	// Sentry Provider launches all sentry-owned background goroutines:
	// MultiClient stream loops, StatusDataProvider refresh loop,
	// execution-P2P layer (message listener, peer tracker, publisher),
	// and the peer-count logger. See node/components/sentry/provider.go.
	if err := s.sentryProvider.Start(s.sentryCtx); err != nil {
		return err
	}

	stageLoopDispatcher := execmodule.NewDispatcher(s.chainConfig, s.blockReader, s.notifications.Events, s.notifications.StateChangesConsumer, execmodule.NewReceiptsLoader(s.chainConfig, s.blockReader, receipts.NewGenerator(s.config.Dirs, s.blockReader, s.engine, nil, 5*time.Minute)), s.logger)
	hook := stageloop.NewHook(s.sentryCtx, s.notifications, s.stagedSync, s.chainConfig, s.logger, stageLoopDispatcher, s.sentryProvider.Client.SetStatus, s.sentryProvider.StatusDataProvider, s.sentryProvider.ExecutionP2PPublisher, s.blockReader)

	currentTDProvider := func() *uint256.Int {
		currentTD, err := readCurrentTotalDifficulty(context.Background(), s.chainDB, s.blockReader)
		if err != nil {
			panic(err)
		}
		return currentTD
	}

	if chainspec.IsChainPoS(s.chainConfig, currentTDProvider) {
		go s.execModule.Start(s.sentryCtx, hook)
	}

	if s.txPool != nil {
		// We start the transaction pool on startup, for a couple of reasons:
		// 1) Hive tests requires us to do so and starting it from eth_sendRawTransaction is not viable as we have not enough data
		// to initialize it properly.
		// 2) we cannot propose for block 1 regardless.
		s.bgComponentsEg.Go(func() error {
			defer s.logger.Info("[devp2p] txn pool goroutine terminated")
			err := s.txPool.Run(s.sentryCtx)
			if err != nil && !errors.Is(err, context.Canceled) {
				s.logger.Error("[devp2p] Run error", "err", err)
			}
			return err
		})
	}

	if s.shutterPool != nil {
		s.bgComponentsEg.Go(func() error {
			defer s.logger.Info("[shutter] pool goroutine terminated")
			err := s.shutterPool.Run(s.sentryCtx)
			if err != nil && !errors.Is(err, context.Canceled) {
				s.logger.Error("[shutter] Run error", "err", err)
			}
			return err
		})
	}

	return nil
}

// Stop implements node.Service, terminating all internal goroutines used by the
// Ethereum protocol.
func (s *Ethereum) Stop() error {
	s.caplinMu.Lock()
	// Stop all the peer-related stuff first.
	s.sentryCancel()
	s.caplinMu.Unlock()
	if s.unsubscribeEthstat != nil {
		s.unsubscribeEthstat()
	}
	if s.unsubscribeWitnessCache != nil {
		s.unsubscribeWitnessCache()
	}
	if s.components != nil && s.components.Downloader != nil {
		s.components.Downloader.Close()
	}
	if s.privateAPI != nil {
		shutdownDone := make(chan bool)
		go func() {
			defer close(shutdownDone)
			s.privateAPI.GracefulStop()
		}()
		select {
		case <-time.After(1 * time.Second): // shutdown deadline
			s.privateAPI.Stop()
		case <-shutdownDone:
		}
	}
	_ = s.engine.Close()
	if err := s.sentryProvider.Close(); err != nil && !errors.Is(err, context.Canceled) {
		s.logger.Error("sentry component close", "err", err)
	}

	// Wait for background goroutines to release DB transactions before closing DB.
	// Background components (txpool, sentry loops, p2p) hold read transactions that
	// must be rolled back before chainDB.Close() can complete.
	if err := s.bgComponentsEg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		s.logger.Error("background component error", "err", err)
	}

	// Detached forkchoice work can hold a database transaction. Shutdown must
	// drain it completely before chainDB.Close rather than continue on a timer.
	if s.execModule != nil {
		s.execModule.Drain()
	}

	// Wait for any in-flight read-ahead warmup goroutines that hold DB read
	// transactions. The read-aheader spawns fire-and-forget goroutines via
	// AddHeaderAndBody during ValidateChain.
	{
		warmCtx, warmCancel := context.WithTimeout(context.Background(), 5*time.Second)
		s.readAheader.WaitForWarmup(warmCtx)
		warmCancel()
	}

	// Wait for the KZG warmup goroutine (spawned in New) to finish. It logs
	// on completion; without this wait a slow warmup can log after the owning
	// scope is gone — in tests that panics the runner ("Log in goroutine
	// after <test> has completed"). InitKZGCtx is bounded (a one-time trusted
	// setup load), so the timeout is a safety valve only.
	if s.kzgWarmupDone != nil {
		select {
		case <-s.kzgWarmupDone:
		case <-time.After(30 * time.Second):
			s.logger.Warn("KZG warmup goroutine still running at shutdown")
		}
	}

	// Drain the in-flight block retire before chainDB.Close.
	if s.components != nil && s.components.Storage != nil {
		s.components.Storage.Close()
	}

	s.chainDB.Close()

	if s.execModule != nil {
		s.execModule.Close()
	}

	return nil
}

func (s *Ethereum) ChainDB() kv.RwDB {
	return s.chainDB
}

func (s *Ethereum) ChainConfig() *chain.Config {
	return s.chainConfig
}

func (s *Ethereum) GenesisBlock() *types.Block {
	return s.genesisBlock
}

func (s *Ethereum) CaplinError() <-chan error {
	return s.caplinErr
}

func (s *Ethereum) StagedSync() *stagedsync.Sync {
	return s.stagedSync
}

func (s *Ethereum) PipelineStagedSync() *stagedsync.Sync {
	return s.pipelineStagedSync
}

func (s *Ethereum) Notifications() *shards.Notifications {
	return s.notifications
}

func (s *Ethereum) SentryCtx() context.Context {
	return s.sentryCtx
}

func (s *Ethereum) SentryControlServer() *sentry_multi_client.MultiClient {
	return s.sentryProvider.Client
}

func (s *Ethereum) BlockIO() (dbservices.FullBlockReader, *blockio.BlockWriter) {
	return s.blockReader, s.blockWriter
}

func (s *Ethereum) TxpoolServer() txpoolproto.TxpoolServer {
	return s.txPoolGrpcServer
}

func (s *Ethereum) TxPool() *txpool.TxPool {
	return s.txPool
}

func (s *Ethereum) ExecutionModule() *execmodule.ExecModule {
	return s.execModule
}

// RemoveContents is like dir.RemoveAll, but preserve dir itself
func RemoveContents(dirname string) error {
	d, err := os.Open(dirname)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// ignore due to windows
			_ = os.MkdirAll(dirname, 0o755)
			return nil
		}
		return err
	}
	defer d.Close()
	files, err := dir.ReadDir(dirname)
	if err != nil {
		return err
	}
	for _, file := range files {
		err = dir.RemoveAll(filepath.Join(dirname, file.Name()))
		if err != nil {
			return err
		}
	}
	return nil
}

func readCurrentTotalDifficulty(ctx context.Context, db kv.RwDB, blockReader dbservices.FullBlockReader) (*uint256.Int, error) {
	var currentTD *uint256.Int
	err := db.View(ctx, func(tx kv.Tx) error {
		h, err := blockReader.CurrentBlock(tx)
		if err != nil {
			return err
		}
		if h == nil {
			currentTD = nil
			return nil
		}

		currentTD, err = rawdb.ReadTd(tx, h.Hash(), h.NumberU64())
		return err
	})
	return currentTD, err
}

func (s *Ethereum) Sentinel() sentinelproto.SentinelClient {
	return s.sentinel
}

func (s *Ethereum) DataDir() string {
	return s.config.Dirs.DataDir
}

func setDefaultMinerGasLimit(config *ethconfig.Config, chainConfig *chain.Config) {
	if config.Builder.GasLimit == nil {
		gasLimit := ethconfig.DefaultBlockGasLimitByChain(chainConfig)
		config.Builder.GasLimit = &gasLimit
	}
}

func newMCPRPCServer(apis []rpc.API, cfg *httpcfg.HttpCfg, logger log.Logger) (*rpc.Server, error) {
	srv := rpc.NewServer(cfg.RpcBatchConcurrency, cfg.TraceRequests, cfg.DebugSingleRequest, cfg.RpcStreamingDisable, logger, cfg.RPCSlowLogThreshold)
	mcpNamespaces := []string{"eth", "erigon", "ots", "txpool", "net", "admin", "debug", "trace"}
	for _, api := range apis {
		if !slices.Contains(mcpNamespaces, api.Namespace) {
			continue
		}
		if err := srv.RegisterAPI(api); err != nil {
			return nil, err
		}
	}
	return srv, nil
}
