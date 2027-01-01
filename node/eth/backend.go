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
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/holiman/uint256"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/forkexport"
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
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/mem"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node"
	caplincomp "github.com/erigontech/erigon/node/components/caplin"
	forkcomp "github.com/erigontech/erigon/node/components/fork"
	manifestexchange "github.com/erigontech/erigon/node/components/manifest_exchange"
	sentrycomp "github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	storagecomp "github.com/erigontech/erigon/node/components/storage"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/ops"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/views"
	"github.com/erigontech/erigon/node/components/swarmauth"
	"github.com/erigontech/erigon/node/components/tracker"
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
	"github.com/erigontech/erigon/p2p/forkid"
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

	// snapshotIdentity is this node's own SCID log. Nil when the node has
	// no key to bind.
	snapshotIdentity *snapshotauth.NodeIdentity

	// snapshotTracker serves a BitTorrent tracker for the swarm. Nil unless
	// the operator gave it a port.
	snapshotTracker *tracker.Service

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
	mergeOp                   *ops.Merge
	// caplinService owns the in-process Caplin goroutine lifecycle so
	// the CL flow-orchestrator can Restart it on flow.UnwindCompleted.
	// Nil when InternalCL is off or the network has no embedded support.
	caplinService *caplincomp.CaplinService
	// caplinNetwork holds the p2p stack Caplin runtimes share, so a
	// restart keeps the peer set it took an hour to discover.
	caplinNetwork *caplin1.NetworkSession

	// manifestExchange is the consumer-side chain.toml v2 fetch
	// component. Stored so SetFork Phase 2 can reach it during
	// transitions; nil for setups without lifecycle-driven storage.
	manifestExchange *manifestexchange.Provider

	// caplinLaunchBuilder produces a caplincomp.LaunchFn bound to a
	// target chain.Config. Populated at backend construction so
	// SetFork can rebind Caplin's launch closure across a chain-
	// config swap. Nil when Caplin isn't wired in this deployment.
	caplinLaunchBuilder func(*chain.Config) caplincomp.LaunchFn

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

// shutdownOnFatal builds the hook a component calls when it has died for good.
// The cause is queued where the caller of Serve reads it, so the node reports
// why it stopped and not only that it did; a component that exits without one
// still has to end Serve, so a cause is invented rather than left absent.
//
// Closing the stack is left to Serve, which does it once the node has started.
// A hook that closed it first would leave Serve unable to start the node at
// all, and the cause would never be read.
func shutdownOnFatal(cancel context.CancelFunc, fatal chan<- error, logger log.Logger) func(error) {
	return func(cause error) {
		if !errors.Is(cause, context.Canceled) {
			if cause == nil {
				cause = errors.New("caplin exited without an error")
			}
			logger.Error("could not start caplin", "err", cause)
			if fatal != nil {
				select {
				case fatal <- cause:
				default:
				}
			}
		}
		cancel()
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
			return nil, err
		}
	}

	blobsFromSlot := caplinConfig.Retention.Sidecars.Slot
	embeddedCaplin := config.InternalCL && (clparams.EmbeddedSupported(config.NetworkID) || caplinConfig.IsDevnet())
	if embeddedCaplin {
		beaconCfg := devnetBeacon
		if beaconCfg == nil {
			_, beaconCfg = clparams.GetConfigsByNetwork(clparams.NetworkType(config.NetworkID))
		}
		chain := config.Snapshot.ChainName
		if config.GenesisFromFile {
			chain = ""
		}
		var err error
		blobsFromSlot, err = caplin1.ResolveCaplinRetention(ctx, stack.Config().Dirs, chain, &caplinConfig, beaconCfg, false, logger)
		if err != nil {
			return nil, fmt.Errorf("resolve Caplin retention: %w", err)
		}
		config.CaplinConfig.Retention = caplinConfig.Retention
	}

	options := newOptions{}
	for _, opt := range opts {
		opt(&options)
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

	dirs := stack.Config().Dirs

	// Startup auto-recovery of staged adoption. A policy=auto node that
	// crashed between writing a batch's ready-marker and finishing the
	// cutover left a marked, validated batch under <datadir>/temp.
	// Complete the cutover here — before RemoveContents wipes temp and
	// before any snapshot file is opened. policy=stage/warn deliberately
	// leave marked batches for the operator's `erigon snapshots adopt`.
	if pol, perr := snapshotsync.ParseAdoptionPolicy(config.Snapshot.AdoptionPolicy); perr == nil && pol == snapshotsync.AdoptionAuto {
		recovered, rerr := snapshotinv.RecoverStagedAdoptions(dirs.Snap, dirs.Tmp, false, logger)
		if rerr != nil {
			logger.Warn("staged-adoption startup recovery failed", "err", rerr)
		}
		for _, b := range recovered {
			logger.Info("staged-adoption startup recovery: cut over", "batch", b.Name, "files", len(b.Files))
		}
	}

	tmpdir := dirs.Tmp
	if err := RemoveContents(tmpdir); err != nil { // clean it on startup
		return nil, fmt.Errorf("clean tmp dir: %s, %w", tmpdir, err)
	}

	// Assemble the Ethereum object
	stack.Config().ExecWorkerCount = config.Sync.ExecWorkerCount
	rawChainDB, err := node.OpenDatabase(ctx, stack.Config(), dbcfg.ChainDB, "", false, logger)
	if err != nil {
		return nil, err
	}
	latestBlockBuiltStore := builder.NewLatestBlockBuiltStore()

	if err := rawChainDB.Update(context.Background(), func(tx kv.RwTx) error {
		var notChanged bool

		inConfig := config.PersistReceiptsCacheV2
		notChanged, config.PersistReceiptsCacheV2, err = kvcfg.PersistReceipts.EnsureNotChanged(tx, inConfig)
		if err != nil {
			return err
		}
		if !notChanged {
			logger.Warn("--prune.include-receipts differs from the value stored in the datadir; using the stored value (changing it requires a fresh datadir)", "inDB", config.PersistReceiptsCacheV2, "inConfig", inConfig)
		}
		rcacheOff, err := kvcfg.SnapNamespaceOff("rcache").Enabled(tx)
		if err != nil {
			return err
		}
		if rcacheOff {
			logger.Warn("[storage] rcache stays off: an unwind turned it off because nothing could bring its invalidated range back", "inConfig", config.PersistReceiptsCacheV2)
			config.PersistReceiptsCacheV2 = false
		}
		if config.PersistReceiptsCacheV2 {
			statecfg.EnableHistoricalRCache()
		}

		if err := checkAndSetCommitmentHistoryFlag(tx, dirs, config); err != nil {
			return err
		}

		if err := rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, blobsFromSlot); err != nil {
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

		// Persist the snapshot-flow mode flags so omitting one on
		// restart doesn't silently downgrade the datadir. Flipping a
		// persisted value via CLI is refused at startup.
		type snapModeFlag struct {
			name string
			key  kvcfg.ConfigKey
			ptr  *bool
		}
		snapModes := []snapModeFlag{
			{"--snap.lifecycle-driven-by-storage", kvcfg.SnapLifecycleDrivenByStorage, &config.Snapshot.LifecycleDrivenByStorage},
			{"--snap.p2p-manifest", kvcfg.SnapP2PManifest, &config.Snapshot.P2PManifest},
			{"--snap.bootstrap-from-preverified", kvcfg.SnapBootstrapFromPreverified, &config.Snapshot.BootstrapFromPreverified},
		}
		for _, f := range snapModes {
			notChanged, enabled, terr := f.key.EnsureNotChanged(tx, *f.ptr)
			if terr != nil {
				return terr
			}
			if !notChanged {
				return fmt.Errorf("%s changed since the datadir was created (datadir=%v, cli=%v); changing this flag mid-life is prohibited — pass the same value as the persisted one, or reset the datadir to adopt the new value", f.name, enabled, *f.ptr)
			}
			*f.ptr = enabled
		}

		// Persist the trust-root universe fingerprint. The effective
		// trust spec = compiled-in chain default, optionally
		// overridden by --snapshot.trust-roots. Hashing the parsed
		// root set (rather than the spec string) tolerates harmless
		// reordering / whitespace changes while still rejecting
		// authority rotation. An empty / "any" spec persists the
		// fingerprint of an empty root set; flipping to a populated
		// spec later still trips this gate, which is intended (going
		// from trust-everyone to a specific universe is a real
		// trust-posture change).
		// config.Genesis (and its chain config) is nil for some dev/test node
		// setups; an absent chain name resolves to an empty embedded trust spec,
		// i.e. the fingerprint of an empty root set — the same as an "any" spec.
		var mxChainName string
		if config.Genesis != nil && config.Genesis.Config != nil {
			mxChainName = config.Genesis.Config.ChainName
		}
		// Whether a root can be resolved at all is the snapshot-distribution
		// startup check's business; this gate only records which universe the
		// datadir was created under, so an unresolvable spec fingerprints the
		// empty set exactly as before.
		trustSpec, resolveErr := snapcfg.ResolveTrustRoots(mxChainName, config.Snapshot.TrustRoots)
		var trustRoots []snapshotauth.TrustRoot
		if resolveErr == nil {
			trustRoots, err = snapshotauth.ParseTrustRoots(trustSpec)
			if err != nil {
				return fmt.Errorf("parsing snapshot trust roots: %w", err)
			}
		}
		return pinTrustRoots(tx, trustRoots)
	}); err != nil {
		return nil, err
	}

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

	// Seed erigondb.toml with the first-start commitment regime (--commitment.plainValues)
	// before genesis-root computation. On a legacy datadir GenesisToBlock resolves erigondb
	// settings against the real dir and would create erigondb.toml with the default regime,
	// which the later flag-aware resolve in SetUpBlockReader then reads as pre-existing and
	// drops the flag. Seeding here first makes --commitment.plainValues stick.
	if _, err := state.ResolveErigonDBSettingsWithRefsDefault(dirs, logger, config.Snapshot.NoDownloader, config.CommitmentRefsFirstStart()); err != nil {
		return nil, err
	}

	chainConfig, genesis, err := setupGenesis(rawChainDB, config, dirs, logger, tracer)
	if err != nil {
		return nil, err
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
	blockReader, blockWriter, allSnapshots, temporalDb, err := SetUpBlockReader(ctx, rawChainDB, config.Dirs, config, chainConfig, logger, segmentsBuildLimiter)
	if err != nil {
		rawChainDB.Close()
		return nil, err
	}
	backend.blockSnapshots, backend.blockReader, backend.blockWriter = allSnapshots, blockReader, blockWriter
	backend.chainDB = temporalDb

	// Snapshot inventory — the metadata registry the storage component
	// uses to model file lifecycle (Declared → Downloading → Downloaded
	// → Indexing → Indexed → Validating → Advertisable). Created here
	// because both storage.Provider.Initialize and the SetAwaiter calls
	// below need a shared reference. See
	// docs/plans/20260501-storage-lifecycle-spec.md.
	inv := snapshotinv.NewInventory()

	// Initialize extracted components.
	//
	// Downloader is initialized here; OnFilesChange file-change callbacks
	// are registered inside storage.Provider.Initialize (see BuildStorage
	// call further below), not in backend.go.
	backend.components, err = nodebuilder.New(ctx)
	if err != nil {
		return nil, err
	}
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
	// Aggregator + IndexWorkers feed productionIndexBuilder when the lifecycle
	// driver is active (LifecycleDrivenByStorage). The structural cast through
	// kv.TemporalRwDB.Agg() avoids importing temporal/state at this layer.
	var agg *state.Aggregator
	if dbWithAgg, ok := temporalDb.(interface{ Agg() any }); ok {
		if a, ok := dbWithAgg.Agg().(*state.Aggregator); ok {
			agg = a
		}
	}
	// Pass the aggregator through the StateAggregator interface, but keep
	// the Deps field a true nil interface when there is no aggregator —
	// a typed-nil *state.Aggregator boxed into the interface would defeat
	// the storage Provider's `Aggregator != nil` guards.
	var aggDep storagecomp.StateAggregator
	if agg != nil {
		aggDep = agg
	}
	if err := backend.components.BuildStorage(storagecomp.Deps{
		Ctx:              ctx,
		ChainDB:          temporalDb,
		BlockReader:      blockReader,
		BlockWriter:      blockWriter,
		AllSnapshots:     allSnapshots,
		ChainConfig:      chainConfig,
		Genesis:          genesis,
		Config:           config,
		DBEventNotifier:  backend.notifications.Events,
		DownloaderClient: backend.downloaderClient,
		RepublishChainToml: func() error {
			// Re-publish chain.toml after retire/merge produces fresh
			// snapshot files (called from OnFilesChange). Downloader
			// emits V1 + V2 internally when SetInventory has been
			// called; the ENR ends pointing at the V2 info-hash.
			// nil-safe on consumer-only nodes.
			if backend.components == nil || backend.components.Downloader == nil ||
				backend.components.Downloader.Downloader == nil {
				return nil
			}
			return backend.components.Downloader.Downloader.PublishLocalChainToml()
		},
		Inventory:    inv,
		Aggregator:   aggDep,
		IndexWorkers: estimate.IndexSnapshot.Workers(),
		// PostIndexedSeed: invoked by the orchestrator after every
		// phase-1 file reaches LifecycleIndexed AND snapshots.OpenFolder
		// + aggregator.OpenFolder have run, but BEFORE
		// InitialStateReady fires. Populates kv.HeaderTD + canonical
		// hash pointers from frozen headers via FillDBFromSnapshots.
		// Without this, Caplin's BlockCollector.Flush errors with
		// "parent's total difficulty not found" for the snapshot tip
		// because no other code path seeds TD for blocks in the
		// snapshot range. See
		// docs/plans/20260518-storage-owns-post-download-pipeline.md.
		PostIndexedSeed: func(seedCtx context.Context) error {
			return temporalDb.Update(seedCtx, func(tx kv.RwTx) error {
				return rawdbreset.FillDBFromSnapshots("storage.postIndexed", seedCtx, tx, dirs, blockReader, logger)
			})
		},
		// PostIndexedSeed fires once, latched behind phase-1 indexing.
		// Downloads keep extending frozen coverage after that, and those
		// blocks never reach InsertBlocks, so their TD would stay absent
		// permanently. Seed the delta on every file-set change instead.
		SnapshotSeedExtend: func(seedCtx context.Context) error {
			return temporalDb.Update(seedCtx, func(tx kv.RwTx) error {
				return rawdbreset.ExtendTDFromSnapshots("storage.seedExtend", seedCtx, tx, blockReader, logger)
			})
		},
		SegmentsBuildLimiter: segmentsBuildLimiter,
		Logger:               logger,
	}); err != nil {
		return nil, err
	}

	// Layer 1 canonical quorum view
	// (docs/plans/20260520-chaintoml-ucan-flow-spec.md). The view is the
	// node's ledger: a pinned genesis v0 — the settled history it never has
	// to earn quorum on — plus the entries quorum has promoted on top. A
	// datadir that has never pinned a v0 takes the chain's preverified set;
	// a fork takes the pre-cut set `snapshots fork-from` pinned for it.
	// Both snapshot-distribution branches below require the view, so a
	// chain with no v0 source at all is a configuration error, not a
	// reason to fall back to guessing canonicity from connected peers.
	var canonicalView *snapshotsync.CanonicalView
	var canonicalGenesis snapcfg.PreverifiedItems
	// What peers say they hold, kept apart from what they say is canonical.
	// Nothing selects sources from it yet; collecting it is what lets that
	// be built against real documents rather than an assumed shape.
	residencyView := downloader.NewResidencyView()
	if config.Snapshot.P2PManifest || config.Snapshot.LifecycleDrivenByStorage {
		canonicalGenesis, err = snapcfg.PinnedGenesisFor(dirs.Snap, chainConfig.ChainName, config.Snapshot.TrustPosture)
		if err != nil {
			return nil, fmt.Errorf("canonical genesis v0: %w", err)
		}
		qc := snapcfg.QuorumConfigFor(chainConfig.ChainName)
		if config.Snapshot.QuorumFloor > 0 {
			qc.QFloor = config.Snapshot.QuorumFloor
		}
		canonicalView = snapshotsync.NewCanonicalView(canonicalGenesis, qc)

		// Restore quorum progress across restarts: the view's observations
		// and promotions are persisted to the snapshot dir and reloaded
		// here so a restart does not reset the view to bare genesis.
		viewStatePath := filepath.Join(dirs.Snap, snapshotsync.CanonicalViewStateFile)
		if data, rerr := os.ReadFile(viewStatePath); rerr == nil {
			if rerr := canonicalView.RestoreState(data); rerr != nil {
				logger.Warn("manifest_exchange: discarding unreadable canonical view state", "err", rerr)
			}
		}
		logger.Info("manifest_exchange: canonical quorum view enabled",
			"genesis_entries", len(canonicalGenesis), "quorum_floor", qc.QFloor,
			"restored_version", canonicalView.Version())

		go func() {
			t := time.NewTicker(2 * time.Minute)
			defer t.Stop()
			flush := func() {
				data, merr := canonicalView.MarshalState()
				if merr != nil {
					logger.Warn("manifest_exchange: marshal canonical view state", "err", merr)
					return
				}
				if werr := os.WriteFile(viewStatePath, data, 0o644); werr != nil {
					logger.Warn("manifest_exchange: persist canonical view state", "err", werr)
				}
			}
			for {
				select {
				case <-ctx.Done():
					flush()
					return
				case <-t.C:
					flush()
				}
			}
		}()
	}

	// Hand the storage component's inventory to the downloader so
	// PublishLocalChainToml emits V2 sidecars alongside V1. Required
	// for consumer-side manifest_exchange to fetch a usable manifest.
	// Gated on --snap.p2p-manifest to match the ENR-updater wiring
	// below at backend.go:1118 — without the flag the publisher's
	// fingerprint guard rejects every emit, producing only error logs.
	// Which signature suites this chain's identities are built from and
	// checked against. A fork inherits its parent's, so being forked cannot
	// quietly undo a move to a stronger suite.
	//
	// Narrowing verification is the half that matters: minting stronger keys
	// while still accepting the weaker suite buys nothing, because an
	// attacker simply presents an identity in the weaker one. Resolved here
	// rather than beside the identity, so a suite this binary does not know
	// is reported whether or not this node publishes manifests.
	sigPolicy, err := snapcfg.ResolveSignaturePolicy(chainConfig.ChainName,
		config.Snapshot.SignatureSuites, chainConfig.Parent)
	if err != nil {
		return nil, fmt.Errorf("snapshot signature policy: %w", err)
	}
	mintSuite, err := scid.SuiteByName(sigPolicy.Mint)
	if err != nil {
		return nil, fmt.Errorf("snapshot signature policy: %w", err)
	}
	acceptSuites, err := scid.SuitesByName(sigPolicy.Accept)
	if err != nil {
		return nil, fmt.Errorf("snapshot signature policy: %w", err)
	}
	scid.AcceptOnly(acceptSuites...)
	logger.Info("[snapshotauth] signature policy", "mint", sigPolicy.Mint,
		"accept", sigPolicy.Accept, "chain", chainConfig.ChainName)

	// An authorized swarm needs both halves, and they are settled in
	// different places: what this node can prove about itself, and what it
	// demands of others.
	var swarmBundle func(context.Context) ([]byte, error)
	var swarmGate *swarmauth.Gate
	var forkPublic *downloader.PublicSet

	if backend.components.Downloader != nil && backend.components.Downloader.Downloader != nil &&
		backend.components.Storage != nil && config.Snapshot.P2PManifest {
		backend.components.Downloader.Downloader.SetInventory(backend.components.Storage.Inventory)

		// Wire the producer-side self-check
		// (docs/plans/20260515-three-layer-snapshot-distribution.md):
		// every RollingV2Publisher.Publish flattens its outgoing
		// ChainTomlV2 and runs snapshotsync.CheckOwnAdvertisement
		// against the currently-loaded canonical chain.toml. Failure
		// returns an error from Publish; the call site in
		// db/downloader/downloader.go logs at Warn and the node
		// continues running (this generation is skipped; next
		// inventory-change publish retries). Lives here because
		// db/snapshotsync imports db/downloader and the reverse
		// would be a cycle.

		// Phase 7c minority-detection trigger. The producer self-check
		// runs on every RollingV2Publisher.Publish; when it finds this
		// node advertising a non-canonical hash for a quorum-promoted
		// file it hands the verdict to triggerAdoption, which runs
		// staged adoption out of band (a network fetch + validation +
		// cutover must not block the publish path). adoptionRunning is
		// a single-flight guard — only one adoption in flight; a failed
		// run resets it so the next publish retries.
		adoptionPolicy, apErr := snapshotsync.ParseAdoptionPolicy(config.Snapshot.AdoptionPolicy)
		if apErr != nil {
			return nil, fmt.Errorf("invalid --snapshot.adoption-policy: %w", apErr)
		}
		var adoptionRunning atomic.Bool
		triggerAdoption := func(verdict *snapshotsync.MinorityVerdict) {
			if !adoptionRunning.CompareAndSwap(false, true) {
				return // an adoption is already in flight
			}
			version := canonicalView.Version()
			go func() {
				defer adoptionRunning.Store(false)
				res, err := backend.components.Storage.RunStagedAdoption(backend.sentryCtx, storagecomp.AdoptionRequest{
					Verdict:          verdict,
					Policy:           adoptionPolicy,
					CanonicalVersion: fmt.Sprint(version),
					PruneMode:        config.Prune,
					Downloader:       backend.components.Downloader,
				})
				if err != nil {
					logger.Error("staged adoption failed", "err", err)
					return
				}
				logger.Info("staged adoption", "outcome", res.Outcome, "reason", res.Reason)
			}()
		}

		// A local file that backs no metainfo is replaced the same way a
		// minority file is: stage the wanted bytes, validate them, swap them
		// in by rename. The downloader cannot do it itself — the torrent
		// client completes a file in place and would truncate an inode the
		// aggregator may have mapped.
		backend.components.Downloader.Downloader.SetReplacementHandler(func(name string, want metainfo.Hash) {
			logger.Warn("[snapshot-flow] replacing a local file that backs no metainfo",
				"name", name, "want", want.HexString())
			triggerAdoption(&snapshotsync.MinorityVerdict{
				Adopt: []snapshotsync.AdvertisementMismatch{{
					Name:          name,
					CanonicalHash: want.HexString(),
				}},
			})
		})

		// Adoption grace window. A minority verdict must persist for
		// config.Snapshot.AdoptionGrace before staging is triggered, so a
		// transient swarm disagreement — a brief quorum flap, or this
		// node's own fresh publish not yet observed by peers — settles
		// instead of kicking off a network fetch + cutover. A self-check
		// that comes back clean within the window cancels the pending
		// trigger. Grace 0 → triggerAdoption fires on first detection.
		adoptionGate := snapshotsync.NewAdoptionGraceGate(config.Snapshot.AdoptionGrace, triggerAdoption)
		var withheldMemo snapshotsync.WithheldMemo

		backend.components.Downloader.Downloader.SetManifestSelfCheck(func(m *downloader.ChainTomlV2) error {
			// The canonical view is the runtime source of truth: every
			// published advertisement is checked against what quorum
			// currently says, not against the preverified set the node
			// started from, which would advertise a stale tip.
			canonicals := []snapcfg.PreverifiedItems{canonicalView.Canonical()}

			// A name the canonical set holds under different bytes is not this
			// node's to offer: a peer asking for it would be told to expect
			// bytes we do not have. Withhold it rather than advertise it, and
			// take the mismatch to adoption so the canonical copy is fetched
			// and the name becomes serveable again.
			//
			// This is reached in ordinary operation, not only on corruption: an
			// unwind cuts a canonical range at its target and the merge ladder
			// later rebuilds that name from the cut file plus re-collated
			// steps, which cannot reproduce the original.
			undeliverable := snapshotsync.UndeliverableEntries(
				downloader.ChainTomlV2ToItems(m), canonicals)
			if len(undeliverable) > 0 {
				names := make(map[string]struct{}, len(undeliverable))
				for i := range undeliverable {
					names[undeliverable[i].Name] = struct{}{}
				}
				withheld := m.Withhold(names)
				// Withholding recurs on every publish, seconds apart. Saying so
				// each time is how a real signal becomes background noise, so
				// only a change in the set is worth a warning.
				if withheldMemo.Changed(withheld) {
					logger.Warn("publisher self-check: withholding entries this node cannot deliver",
						"count", len(withheld), "example", withheld[0], "policy", adoptionPolicy)
				} else {
					logger.Debug("publisher self-check: still withholding",
						"count", len(withheld))
				}
				if adoptionGate.Arm(&snapshotsync.MinorityVerdict{Adopt: undeliverable}) {
					logger.Info("publisher self-check: deferring adoption for grace window",
						"grace", config.Snapshot.AdoptionGrace)
				}
			} else {
				if withheldMemo.Changed(nil) {
					logger.Info("publisher self-check: nothing withheld — every advertised name is deliverable")
				}
				if adoptionGate.Clear() {
					logger.Info("publisher self-check: minority cleared within grace window — adoption cancelled")
				}
			}

			// Nothing undeliverable is advertised now, so this only reports a
			// disagreement the withholding did not cover.
			verdict, err := snapshotsync.CheckOwnAdvertisement(
				downloader.ChainTomlV2ToItems(m), canonicalGenesis, canonicals)
			if err != nil {
				return err
			}
			if verdict != nil {
				logger.Warn("publisher self-check: minority entries remain after withholding",
					"count", len(verdict.Adopt), "policy", adoptionPolicy)
			}
			return nil
		})

		// A producer deciding what is missing from the disk cannot see that
		// the name it is about to write is one the swarm has already agreed.
		// Without this the build races the download and the node keeps
		// whichever landed second, under a name whose agreed bytes are the
		// other. Publication answers it; a live transfer is only one way a
		// published name reaches the disk. A standing claim of this node's own
		// takes the name back — see Provider.OwnedByDownloader.
		if dl := backend.components.Downloader.Downloader; dl != nil {
			ownedByDownloader := dl.ComingByName
			if st := backend.components.Storage; st != nil && st.Orchestrator != nil {
				ownedByDownloader = func(name string) bool {
					return st.OwnedByDownloader(name, dl.ComingByName)
				}
			}
			if allSnapshots != nil {
				allSnapshots.SetDownloadable(ownedByDownloader)
			}
			if agg != nil {
				agg.SetDownloadable(ownedByDownloader)
			}
			logger.Info("[snapshot-flow] producers will defer to names the downloader owns")
		}

		// The node's own identity, and the proof bundle it publishes under.
		// The bundle is what a consumer walks to a trust root: either the one
		// an operator granted this node at --snapshot.delegation, or one the
		// node mints for itself, which reaches no root but its own.
		nodeIdentity, identitySigner, ierr := snapshotauth.EnsureNodeIdentity(ctx, dirs.DataDir,
			config.Snapshot.IdentityBackupDir, stack.Config().P2P.PrivateKey, mintSuite, logger)
		if ierr != nil {
			return nil, fmt.Errorf("snapshot node identity: %w", ierr)
		}
		backend.snapshotIdentity = nodeIdentity
		if nodeIdentity != nil && backend.components.Downloader.Downloader != nil {
			logBytes, lerr := scid.MarshalLog(nodeIdentity.Log)
			if lerr != nil {
				return nil, fmt.Errorf("snapshot node identity log: %w", lerr)
			}
			backend.components.Downloader.Downloader.SetIdentityLogSource(func() ([]byte, error) {
				return logBytes, nil
			})
		}
		// A swarm rooted at the development identity publishes its own key, so
		// this node can issue itself a grant under it rather than needing its
		// DID wired into every consumer.
		var devGrantor *snapshotauth.Grantor
		if spec, serr := snapcfg.ResolveTrustRoots(chainConfig.ChainName, config.Snapshot.TrustRoots); serr == nil {
			if devGrantor = snapshotauth.DevGrantorFor(spec); devGrantor != nil {
				logger.Warn("[snapshotauth] publishing under the development trust root — " +
					"its signing key is public, so anything can be granted authority under it")
			}
		}
		if nodeIdentity != nil && backend.components.Downloader.Downloader != nil &&
			(identitySigner != nil || devGrantor != nil || config.Snapshot.DelegationPath != "") {
			grants := []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise}}
			if config.Snapshot.SwarmAuth {
				grants = append(grants, snapshotauth.GrantSpec{Command: snapshotauth.CommandSwarmJoin})
			}
			bundles := &snapshotauth.BundleSource{
				Path:     config.Snapshot.DelegationPath,
				Identity: nodeIdentity,
				Signer:   identitySigner,
				Grantor:  devGrantor,
				Grants:   grants,
			}
			backend.components.Downloader.Downloader.SetDelegationSource(func() ([]byte, error) {
				return bundles.Bundle(ctx, time.Now())
			})
			swarmBundle = func(c context.Context) ([]byte, error) { return bundles.Bundle(c, time.Now()) }
			// What a transport says about these bytes is only as good as that
			// transport. The attestation travels with them instead, so the
			// record's info-hash is a fail-fast check and the content is what
			// finally decides.
			if attestSigner := identitySigner; attestSigner != nil {
				backend.components.Downloader.Downloader.SetContentUCANMinter(func(tomlBytes []byte) ([]byte, error) {
					return snapshotauth.MintAttestation(ctx, nodeIdentity.DID, attestSigner,
						tomlBytes, time.Now().Add(snapshotauth.AttestationValidity))
				})
			}
		}

		// Wire chain identity (fork-spec.md § Identification): every V2
		// manifest generated by this node carries its genesis fork +
		// activated continuous fork schedule. Consumers use these to
		// run an EIP-2124 compatibility early-reject before quorum.
		genesisFork, forks := downloader.BuildChainIdentity(chainConfig, backend.genesisHash, genesis.Time())
		backend.components.Downloader.Downloader.SetChainIdentity(genesisFork, forks)

		// Fork-publisher post-cut-only filter: on a fork chain
		// (chainConfig.Parent != ""), every chain.v2 generation drops
		// pre-cut entries before the manifest is written. Pre-cut
		// files we hold are parent-canonicity (transported via raw BT
		// info-hash discovery on the parent's manifest); listing them
		// in the fork's manifest would impersonate parent canonicity
		// under the fork's trust root. Empty stepToBlock is the safe
		// default — state files classify as straddle and drop, matching
		// what a fork publisher's first retire produces.
		if chainConfig.Parent != "" && chainConfig.CutBlock > 0 {
			backend.components.Downloader.Downloader.SetForkCutBlock(chainConfig.CutBlock, nil)

			// ParentSection stamped on every emitted manifest.
			// EL fields from chain.Config; ParentForks derived from the
			// local chainspec entry for the parent chain — approximate
			// under F.4 (parent forwards-compat).
			parentSection := &downloader.ParentSection{
				Chain:             chainConfig.Parent,
				ManifestHash:      hex.EncodeToString(chainConfig.ParentManifestHash[:]),
				CutBlock:          chainConfig.CutBlock,
				ParentGenesisHash: hex.EncodeToString(chainConfig.ParentGenesisHash[:]),
			}
			if parentSpec, err := chainspec.ChainSpecByName(chainConfig.Parent); err == nil && parentSpec.Config != nil {
				parentGenesisTime := uint64(0)
				if parentSpec.Genesis != nil {
					if g := parentSpec.Genesis(); g != nil {
						parentGenesisTime = g.Timestamp
					}
				}
				_, parentSection.ParentForks = downloader.BuildChainIdentity(parentSpec.Config, parentSpec.GenesisHash, parentGenesisTime)
			}
			backend.components.Downloader.Downloader.SetParentSection(parentSection)
		}
	}

	// Wire wait-on-miss into the read handles. Awaiter is satisfied
	// structurally by *snapshot.Inventory (single method,
	// WaitForReady). RoSnapshots and Aggregator consult it on
	// read-miss so declared-but-not-local files block on ctx instead
	// of hard-failing. See
	// docs/plans/20260501-readhandle-integration.md.
	//
	// Structural double-cast accommodates kv.TemporalRwDB being an
	// interface — the concrete *temporal.DB exposes Agg() any, which
	// returns *state.Aggregator. We avoid importing temporal/state
	// here by reaching for SetAwaiter via the structural interface
	// db/state.Aggregator implements.
	allSnapshots.SetAwaiter(inv)
	allSnapshots.SetProducerMarks(inv)
	if dbWithAgg, ok := temporalDb.(interface{ Agg() any }); ok {
		if agg, ok := dbWithAgg.Agg().(interface {
			SetAwaiter(views.Awaiter)
		}); ok {
			agg.SetAwaiter(inv)
		}
	}

	p2pConfig := stack.Config().P2P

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
		ChainName:        config.Snapshot.ChainName,
		NodesDir:         stack.Config().Dirs.Nodes,
		Events:           backend.notifications.Events,
		Logger:           logger,
		Disable:          stack.Config().DisableSentry,
	})
	if err := backend.sentryProvider.Initialize(ctx); err != nil {
		return nil, err
	}

	// Shared event bus. When storage is running its orchestrator (i.e.
	// LifecycleDrivenByStorage), bind sentry + downloader + manifest_exchange
	// to the same bus so the chain
	//   sentry PeerEvent → manifest_exchange (fetches peer chain.toml.v2)
	//     → flow.PeerManifestReceived → orchestrator → InitialStateReady
	// closes on real peer events. The bus itself is now always-init
	// (the CL component subscribes regardless of orchestrator mode);
	// gate the orchestrator chain on the LifecycleDrivenByStorage flag.
	if bus := backend.components.Storage.Bus(); bus != nil && config.Snapshot.LifecycleDrivenByStorage {
		if err := backend.sentryProvider.BindBus(bus); err != nil {
			return nil, fmt.Errorf("sentry BindBus: %w", err)
		}
		if _, err := backend.sentryProvider.EnablePeerEventAutoWire(ctx); err != nil {
			return nil, fmt.Errorf("sentry EnablePeerEventAutoWire: %w", err)
		}
		if backend.components.Downloader != nil {
			if err := backend.components.Downloader.BindBus(ctx, bus); err != nil {
				return nil, fmt.Errorf("downloader BindBus: %w", err)
			}

			// First-publish gate
			// (docs/plans/20260522-publisher-startup-preflight.md): hold
			// the chain.v2 advertisement until the initial file set is
			// both fully downloaded (flow.InitialDownloadsComplete) AND
			// has settled through the validator chain — infohash check
			// included — to Advertisable or quarantine
			// (flow.InitialValidationComplete). Until then
			// PublishLocalChainTomlV2 is a no-op; on the conjunction the
			// gate opens and the first known-good generation is
			// published. Only wired here, under the orchestrator-running
			// branch — the only configuration where those events fire.
			if dl := backend.components.Downloader.Downloader; dl != nil {
				// A fork initiator boots from `snapshots fork-from` with a
				// pre-populated snapshot dir + a locally-written chain.v2
				// manifest set. Its "first publish" advertises info-hashes
				// the swarm can already fetch; withholding the ENR entry
				// until the InitialDownloadsComplete + InitialValidationComplete
				// AND fires produces a bootstrap stall — consumers scan
				// its peers and see no manifest entry, so the canonical
				// view can't converge. Gate is only useful for the
				// fresh-sync-consumer trajectory where the first
				// publish shouldn't advertise files we can't self-serve;
				// RollingV2Publisher.ManifestSelfCheck covers that safety
				// on every publish independent of this startup gate.
				//
				// Restrict the bypass to permissioned publishers — an
				// explicit --snapshot.delegation attests the operator has
				// an Authority UCAN chained to a trust root. Any node
				// running --chain=<fork> without that credential keeps
				// the gate ON, so an unauthenticated fork participant
				// can't pollute the canonical view with early ENR
				// advertisements before its files pass local validation.
				isForkInitiator := chainConfig.Parent != ""
				isPermissioned := config.Snapshot.DelegationPath != ""
				if !(isForkInitiator && isPermissioned) {
					dl.EnableV2PublishGate()
					firstPublishReady := flow.FirstPublishGateChannel(bus)
					go func() {
						select {
						case <-ctx.Done():
							return
						case <-firstPublishReady:
						}
						dl.OpenV2PublishGate()
						if err := dl.PublishLocalChainToml(); err != nil {
							logger.Warn("[snapshot-flow] first gated chain.toml publish failed", "err", err)
						}
					}()
				}
			}

			mx := &manifestexchange.Provider{}
			backend.manifestExchange = mx
			// Who may be one of our trackers is the gate's answer, not the
			// node's own claim: announcing names every info-hash we hold.
			if dl := backend.components.Downloader.Downloader; dl != nil {
				dl.SetTrackerPermit(mx.TrackerPermit)
			}
			if config.Snapshot.SwarmAuth && chainConfig.Parent != "" {
				forkPublic = downloader.NewPublicSet(chainConfig.ParentManifestHash)
				mx.SetParentFilesPublic(forkPublic.Add)
			}

			// Consumer-side canonical validation + on-disk cache per
			// docs/plans/20260515-three-layer-snapshot-distribution.md.
			// The validator filters each received peer manifest to its
			// canonical-matching subset before it reaches the
			// orchestrator; the cache persists validated manifests as
			// chain.<peer_id>.toml so the node survives restarts and
			// can re-seed peers' manifests for peers that have gone
			// offline.
			mxChainName := config.Genesis.Config.ChainName

			// The download gate asks the ledger instead of re-deriving
			// canonicity from connected peers, which is only ever a
			// partial view of the network.
			if st := backend.components.Storage; st != nil && st.Orchestrator != nil {
				st.Orchestrator.SetCanonicalOracle(canonicalView.IsCanonical)
				st.Orchestrator.SetCatalogue(canonicalView.Canonical)
			}

			// CanonicalHeadRewound → demote orphaned entries. The
			// consumer-side canonical view subordinates to consensus:
			// when storage emits a rewind, the block-axis predicate
			// drops every promoted block file whose range includes
			// any block above ToBlock, and the observation record is
			// dropped so a stale re-Observe cannot re-promote it.
			// State-domain files are deferred (their step-axis
			// ranges need a step→block binding); the predicate is
			// composable via snapshotsync.Or so a future state-axis
			// predicate can stack here. See
			// docs/plans/20260522-canonical-layer-revision.md §5.
			_ = bus.Subscribe(func(e flow.CanonicalHeadRewound) {
				dropped := canonicalView.Demote(snapshotsync.DemoteByRewindPredicate(e.ToBlock))
				if dropped > 0 {
					logger.Info("[canonical-view] demoted on rewind",
						"toBlock", e.ToBlock, "dropped", dropped)
				}
			})

			mx.SetCanonicalValidator(manifestexchange.CanonicalValidator(canonicalView, inv, logger))
			mx.SetResidencyView(residencyView)
			mx.SetAnchorValidator(manifestexchange.AnchorValidator(backend.headerStateRoot(ctx), logger))
			mx.SetCacheDir(filepath.Join(stack.Config().Dirs.Snap, "peer-manifests"))

			// Consumer-side fork-ID early-reject (fork-spec.md
			// § Identification). A peer manifest whose declared chain
			// identity is incompatible with this node's is dropped
			// before any UCAN or canonical-quorum work. Phase 1 of
			// docs/plans/20260522-fork-identification-impl.md.
			{
				localGenesisFork, _ := downloader.BuildChainIdentity(chainConfig, backend.genesisHash, genesis.Time())
				localH, localT := forkid.GatherForks(chainConfig, genesis.Time())
				mx.SetForkIDFilter(manifestexchange.BuildForkIDFilter(
					localGenesisFork, backend.genesisHash, localH, localT))
			}

			// Consumer-side fork post-cut reject: on a fork chain, drop
			// any peer manifest that carries pre-cut entries. Empty
			// stepToBlock matches the publisher-side default at
			// SetForkCutBlock above; unmapped state files classify as
			// straddle → reject. Nil on root chains (CutBlock == 0).
			mx.SetForkPostCutValidator(manifestexchange.BuildForkPostCutValidator(chainConfig.CutBlock, nil))

			// Consumer-side trust gate. Trust roots come from the
			// compiled-in per-chain default (snapcfg.GetEmbeddedTrustRoots),
			// overridden by --snapshot.trust-roots. A missing root is refused
			// except in transition (see snapcfg.InTransition).
			posture := config.Snapshot.TrustPosture
			trust, terr := manifestexchange.TrustConfigFor(mxChainName, config.Snapshot.TrustRoots, posture, config.Snapshot.IdentityLogDir,
				filepath.Join(dirs.DataDir, "snapshot-logs.ratchet"),
				filepath.Join(dirs.DataDir, "snapshot-documents"),
				backend.components.Downloader, chainConfig.CutBlock)
			if terr != nil {
				return nil, terr
			}
			if serr := mx.SetTrust(trust); serr != nil {
				return nil, fmt.Errorf("configuring manifest_exchange trust gate: %w", serr)
			}
			logger.Info("manifest_exchange: trust gate", "trust_roots", config.Snapshot.TrustRoots,
				"transition", snapcfg.InTransition(mxChainName, posture), "verifying", trust != nil)
			if trust != nil {
				// The same roots and the same ratchet: two of either would
				// advance apart over one set of logs.
				swarmGate = &swarmauth.Gate{
					Roots:       trust.Verifier.RootDIDs(),
					RootLogs:    trust.Verifier.RootLogs(),
					Command:     snapshotauth.CommandSwarmJoin,
					Revocations: trust.Revocations,
					Ratchet:     trust.Ratchet,
				}
			}

			if err := mx.BindBus(ctx, bus, backend.components.Downloader, logger); err != nil {
				return nil, fmt.Errorf("manifest_exchange BindBus: %w", err)
			}
			// Re-fire PeerConnected via sentry whenever the legacy
			// chain.toml discovery loop finds a peer advertising a manifest
			// ENR. The original observer-fired PeerConnected may have
			// happened before the peer's ENR propagated the manifest
			// entry; this gives manifest_exchange a second look with a
			// known-populated ENR.
			if dl := backend.components.Downloader.Downloader; dl != nil {
				dl.SetOnPeerWithChainTomlDiscovered(func(peer *downloader.ChainTomlPeer) {
					if peer == nil || peer.Node == nil {
						return
					}
					backend.sentryProvider.PublishPeerConnected(peer.Node)
				})
			}
		}

		// All bus subscribers are now wired: sentry, downloader,
		// manifest_exchange, plus the orchestrator from
		// storage.Initialize. Now safe to fire the synthetic
		// bootstrap-from-preverified manifest — the orchestrator
		// will publish DownloadRequested events and the downloader's
		// SubscribeAsync handler will pick them up. Firing earlier
		// (e.g. from inside storage.Initialize) loses the events
		// because the downloader subscriber doesn't exist yet, and
		// the wedge symptom is indistinguishable from the original
		// no-V2-peer-bootstrap gap this is meant to close.
		backend.components.Storage.BootstrapFromPreverified()

		// Shadow-fork follower path: if the running chain.Config carries
		// a non-empty Parent, publish ForkBootstrapRequired so the
		// manifest_exchange subscriber fetches the parent's V2 manifest
		// by ParentManifestHash. No-op for root chains.
		backend.components.Storage.EmitForkBootstrap()
	}

	// An authorized swarm: the torrent client's own sockets were taken away
	// at construction, so this socket is its only way in or out. A peer that
	// cannot show a /swarm/join grant reaching a configured root never gets
	// as far as the BitTorrent handshake.
	if config.Snapshot.SwarmAuth {
		dl := backend.components.Downloader.Downloader
		switch {
		case dl == nil:
			return nil, errors.New("--snapshot.swarm-auth needs the downloader, which is not running")
		case swarmGate == nil:
			return nil, errors.New("--snapshot.swarm-auth needs the trust gate, which is not configured: " +
				"without roots to check against, no peer could be admitted")
		case swarmBundle == nil:
			return nil, errors.New("--snapshot.swarm-auth needs this node's proof bundle, which is not configured: " +
				"without one this node could not prove its own membership")
		case downloaderCfg == nil || downloaderCfg.ClientConfig == nil:
			return nil, errors.New("--snapshot.swarm-auth needs the downloader's torrent config, which names the port to bind")
		case stack.Config().P2P.PrivateKey == nil:
			return nil, errors.New("--snapshot.swarm-auth needs the devp2p key, which is what this node's identity binds")
		}
		gateRoots, rerr := forkSwarmRoots(chainConfig, swarmGate.Roots)
		if rerr != nil {
			return nil, rerr
		}
		swarmGate.Roots = gateRoots
		socket, serr := swarmauth.Listen(ctx, swarmauth.Config{
			Addr:   fmt.Sprintf(":%d", downloaderCfg.ClientConfig.ListenPort),
			DID:    backend.snapshotIdentity.DID,
			Signer: scid.LocalSigner(stack.Config().P2P.PrivateKey),
			Bundle: swarmBundle,
			Gate:   *swarmGate,
			Logger: logger,
		})
		if serr != nil {
			return nil, fmt.Errorf("authorized swarm socket: %w", serr)
		}
		dl.AttachSwarmSocket(socket)
		if forkPublic != nil {
			pub, perr := swarmauth.ListenPublic(ctx, fmt.Sprintf(":%d", downloaderCfg.ClientConfig.ListenPort), forkPublic.Private)
			if perr != nil {
				return nil, fmt.Errorf("public torrent socket: %w", perr)
			}
			dl.AttachPublicSocket(pub)
			logger.Info("[swarmauth] fork: parent files are served to anyone over TCP, the fork's own to members only",
				"addr", pub.Addr())
		}
		logger.Info("[swarmauth] authorized swarm enabled — QUIC only, and every member needs a grant",
			"addr", socket.Addr(), "did", backend.snapshotIdentity.DID)
	}

	// A tracker answers "who has this info-hash" in one round trip, where a
	// DHT lookup is an iterative crawl. Peers find it from the "tr" entry
	// below, so running one needs no configuration on their side.
	if port := backend.config.TorrentTrackerPort; port > 0 {
		trackerService, err := tracker.Start(ctx, fmt.Sprintf(":%d", port))
		if err != nil {
			return nil, err
		}
		backend.snapshotTracker = trackerService
		logger.Info("[tracker] serving", "port", trackerService.Port())
	}

	// Wire chain.toml ENR updater and P2P discovery after sentry servers are created.
	// Only applies in local downloader mode; remote-downloader mode has nil Downloader.
	// Gated behind --snap.p2p-manifest so default syncs stay on the pre-v2 path and
	// avoid the torrent-name collision between a locally-seeded chain.toml and the
	// downloaded chain.toml.torrent in AddTorrentsFromDisk (see #20615).
	if backend.components.Downloader.Downloader != nil && len(backend.sentryProvider.Servers) > 0 && backend.config.Snapshot.P2PManifest {
		dl := backend.components.Downloader.Downloader
		dl.SetENRUpdater(func(ct enr.Manifest) {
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
					// Resolved at update time and skipped at 0 for the same
					// reason as "bt": a tracker that has stopped answering
					// must not stay advertised.
					if backend.snapshotTracker != nil {
						if port := backend.snapshotTracker.Port(); port > 0 && port <= 65535 {
							p2p.LocalNode().Set(enr.Tracker(port))
						}
					}
					// The locator: which identity this peer claims. A
					// consumer pinning that identity can say no without
					// fetching anything, and the entry never changes, so
					// the log may grow without touching the record.
					if digest, ok := snapshotauth.ENRLocator(backend.snapshotIdentity); ok {
						p2p.LocalNode().Set(digest)
					}
					// Keep the downloader's notion of our own external
					// IP fresh so the peer-sidecar fetch can recognise
					// same-host peers (see fetchPeerSidecar).
					if selfIP := p2p.LocalNode().Node().IP(); selfIP != nil {
						dl.SetSelfIP(selfIP)
					}
					// The ENR fingerprint (node ID) is constant for the
					// node's lifetime; the rolling publisher uses it to
					// name per-node advertisements chain.v2.<enr-fp>.*.
					dl.SetSelfENRFingerprint(downloader.ENRFingerprint([32]byte(p2p.LocalNode().Node().ID())))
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
				// Keep the downloader's notion of our own external IP
				// fresh here too — the enr-updater path only fires when
				// PublishLocalChainToml has something to publish, which
				// it doesn't on a fresh consumer datadir, so without
				// this the same-host loopback fallback never engages.
				if selfIP := p2pSrv.LocalNode().Node().IP(); selfIP != nil {
					dl.SetSelfIP(selfIP)
				}
				dl.SetSelfENRFingerprint(downloader.ENRFingerprint([32]byte(p2pSrv.LocalNode().Node().ID())))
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

		// Activate the downloader's background goroutines (chain.toml
		// discovery loop if P2PManifest is set, torrent peer manager
		// unconditionally). The Provider gates internally on its
		// snapshotCfg + nodeSourceFn — all the per-deployment setters
		// (SetInventory / SetChainIdentity / SetForkCutBlock /
		// SetDelegationSource / SetContentUCANMinter /
		// SetManifestSelfCheck / SetNodeSource etc.) ran above this
		// block. Surface the ManifestReady channel afterwards so
		// stage_snapshots's gate at stage_snapshots.go:190 receives
		// the same channel close that the bus-bridge in
		// node/components/downloader/bus.go promotes to
		// flow.ManifestDiscoveryComplete.
		if err := backend.components.Downloader.Activate(ctx); err != nil {
			return nil, fmt.Errorf("downloader.Activate: %w", err)
		}
		if backend.config.Snapshot.P2PManifest {
			backend.config.Snapshot.ManifestReady = dl.ManifestReady()
		}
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
	//
	// Gated on LifecycleDrivenByStorage: when storage owns the
	// import lifecycle, disk-discovery is the lifecycle driver's
	// job (wire E in node/components/storage/lifecycle/driver.go),
	// and seeding setup happens via OnFilesChange in
	// storage.Provider. Calling AddTorrentsFromDisk in that mode
	// duplicates work the storage component now owns and causes
	// the chain.toml/chain.toml.torrent collision (#20615 +
	// completion plan §5e). Per the architectural rule: the
	// downloader takes its file list from the storage component,
	// not from disk.
	var afterSnapshotDownload func(ctx context.Context) error
	if dp := backend.components.Downloader; dp != nil && dp.Downloader != nil && !backend.config.Snapshot.LifecycleDrivenByStorage {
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

	config.Snapshot.InitialStateReady = backend.components.Storage.InitialStateReady
	// Bridge block-retirement signals onto the storage component's event
	// bus. Stage_snapshots calls these inside its retire orchestration
	// with the [fromBlock, toBlock] range; subscribers on the storage bus
	// see flow.RetirementStarted / flow.RetirementDone carrying the
	// range info that the legacy shards.Events fan-out elides. Safe to
	// invoke unconditionally — the legacy fan-out fires regardless.
	if bus := backend.components.Storage.Bus(); bus != nil {
		config.Snapshot.PublishRetirementStart = func(fromBlock, toBlock uint64) {
			bus.Publish(flow.RetirementStarted{FromBlock: fromBlock, ToBlock: toBlock})
		}
		config.Snapshot.PublishRetirementDone = func(fromBlock, toBlock uint64) {
			bus.Publish(flow.RetirementDone{FromBlock: fromBlock, ToBlock: toBlock})
			// Republish chain.toml after retire/merge; without it,
			// Inventory falls behind disk until the next Provider.Unwind,
			// which then reads a stale manifest and no-ops the snapshot
			// trim — the writable DB resets to toBlock but the on-disk
			// snapshots still cover past it.
			if backend.components != nil && backend.components.Downloader != nil &&
				backend.components.Downloader.Downloader != nil {
				if err := backend.components.Downloader.Downloader.PublishLocalChainToml(); err != nil {
					logger.Warn("[chaintoml] republish after retire/merge failed", "err", err)
				}
			}
		}
	}
	// One worker set for every config that runs ExecV3 over chainDB, blockReader and engine.
	execWorkers := stagedsync.NewExecWorkerCache()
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
	// V2 mode: wire the orchestrator's InitialStateReady so
	// ProcessFrozenBlocks waits for storage's postIndexed (which holds
	// its own MDBX RW tx during FillDBFromSnapshots) before opening
	// the framework's RW tx. Without this, the two writers deadlock.
	if backend.components.Storage != nil && backend.components.Storage.InitialStateReady != nil {
		pipelineExecutor.SetInitialStateReady(backend.components.Storage.InitialStateReady)
		pipelineExecutor.SetInitialStateGateReport(backend.components.Storage.InitialStateGateReport)
	}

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
		newProviderUnwinderAdapter(backend.components.Storage),
		execmodule.WithStateTransitionObserver(options.stateTransitionObserver),
	)
	backend.execModule.SetPublishedSD(backend.notifications.Events.LatestSD)
	// Install the BlockRetire cancellation lever so SetHead's mode-B
	// path can abort an in-flight retire whose range crosses the unwind
	// target; otherwise retire keeps producing .seg/.idx files for
	// blocks the unwind is about to remove.
	backend.execModule.SetBlockRetire(blockRetire)
	if backend.txPool != nil {
		backend.execModule.SetMempoolWarmup(backend.txPool.WarmupTxns)
	}

	var executionEngine executionclient.ExecutionEngine

	// Single EngineBlockDownloader shared by both the direct
	// (single-process Caplin) FCU path and the external RPC path.
	// The direct path uses it to catch-up when Caplin's FCU target
	// runs past a range whose bodies aren't on disk yet (fresh-sync
	// snapshot-tip trail, post-mode-B unwind).
	engineBlockDownloader := engine_block_downloader.NewEngineBlockDownloader(
		ctx,
		logger,
		backend.execModule,
		blockReader,
		backend.chainDB,
		chainConfig,
		config.Sync,
		bbd,
	)

	executionEngine, err = executionclient.NewExecutionClientDirect(chainreader.NewChainReaderEth1(chainConfig, backend.execModule, config.FcuTimeout), txPoolRpcClient, engineBlockDownloader)
	if err != nil {
		return nil, err
	}

	engineBackendRPC := engineapi.NewEngineServer(
		logger,
		chainConfig,
		backend.execModule,
		engineBlockDownloader,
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
	if embeddedCaplin {
		caplinConfig.NetworkId = clparams.NetworkType(config.NetworkID)
		caplinConfig.LoopBlockLimit = uint64(config.LoopBlockLimit)
		// Install the SetHead WS-window cap. Below this depth, peers
		// aren't required to serve the data and Caplin can't reanchor
		// via restart. See docs/plans/20260609-mode-b-cl-rewind-gap.md.
		if _, beaconCfg := clparams.GetConfigsByNetwork(caplinConfig.NetworkId); beaconCfg != nil {
			wsBlocks := beaconCfg.MinEpochsForBlockRequests() * beaconCfg.SlotsPerEpoch
			backend.execModule.SetSetHeadMaxDepthBlocks(wsBlocks)
			logger.Info("[caplin-component] SetHead depth capped at WS window",
				"blocks", wsBlocks, "epochs", beaconCfg.MinEpochsForBlockRequests())
		}
		// Mode-B gap cap disabled: the 5000-block cap treated a symptom
		// of Case-C's snapshot-only walk-back as an architectural limit.
		// Unwind flow should be regime-agnostic; if a wedge exists it's
		// a bug to fix, not a depth to refuse. Running with the cap off
		// to observe actual behaviour under randomized depths.
		backend.execModule.SetSetHeadMaxModeBGapBlocks(0)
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
		eth1Getter := getters.NewExecutionSnapshotReader(ctx, blockReader, backend.chainDB)
		// localBlockTipFn: query the storage component's Inventory for
		// the highest contiguous Local block, so Caplin's canonical-
		// block-tip stop bound reflects what's actually on disk rather
		// than what preverified.toml advertises. Nil-safe: Inventory is
		// nil for non-storage-driven configurations; RunCaplinService
		// falls back to DeriveManifestTips in that case.
		var localBlockTipFn func() uint64
		if backend.components.Storage != nil && backend.components.Storage.Inventory != nil {
			inv := backend.components.Storage.Inventory
			localBlockTipFn = func() uint64 {
				view := inv.View()
				defer view.Close()
				// LocalBlockTipCappedAt clamps the inventory's optimistic
				// tip (counted by on-disk presence) to what the aggregator
				// can actually back.
				return view.LocalBlockTipCappedAt(blockReader.FrozenBlocks())
			}
		}
		// Construct the CL flow-orchestrator component once. It
		// survives across CaplinService restarts: bus subscription is
		// one-shot, but the Restarter target gets re-pointed at the
		// service each restart. Nil-safe: when no storage bus is
		// available (test/dev paths), CL restart on user-initiated
		// SetHead will not fire and SetHead's publish is a no-op.
		caplinProvider := caplincomp.NewProvider(logger)
		// Only an accepted forkchoice update moves this past the unwind
		// target, and only Caplin issues one, so the component reads it as
		// proof the consensus layer bridged the unwind by itself. Errors
		// report no progress, which keeps the unconditional restart.
		if backend.execModule != nil {
			caplinProvider.SetExecutionHead(func() uint64 {
				header, err := backend.execModule.CurrentHeader(ctx)
				if err != nil || header == nil {
					return 0
				}
				return header.Number.Uint64()
			})
		}
		if storageBus := backend.components.Storage.Bus(); storageBus != nil {
			if err := caplinProvider.BindBus(storageBus); err != nil {
				return nil, fmt.Errorf("caplin component BindBus: %w", err)
			}
			backend.execModule.SetEventBus(storageBus)
			logger.Info("[caplin-component] wired and subscribed to flow.UnwindCompleted")
			if err := storageBus.SubscribeAsync(func(e flow.RangeRefillNeeded) {
				backend.produceRefillRange(ctx, e, logger)
			}); err != nil {
				return nil, fmt.Errorf("subscribe flow.RangeRefillNeeded: %w", err)
			}
		} else {
			logger.Warn("[caplin-component] storage bus is nil; CL restart on user-initiated SetHead will NOT fire")
		}
		// caplinLaunchBuilder captures the non-chain-config-derived
		// inputs Caplin needs (execution engine, dirs, eth1 accessor,
		// downloader, credentials, semaphore, BlockHeadersReady,
		// tip-block fn) so SetFork can produce a fresh launch closure
		// against a target chain.Config without re-collecting them.
		// Same-family transitions (fork children inheriting parent's
		// CaplinConfig) produce a functionally-equivalent closure; the
		// hook is where cross-family recomputation of CaplinConfig
		// would live.
		// Re-evaluated on every Caplin launch, not sampled once: a restart
		// after an unwind must wait again, and the headers-ready channel on
		// its own cannot say that — it closes for good on the first pass.
		headersOpened := backend.components.Storage.BlockHeadersReady
		execReady := func() bool {
			if headersOpened != nil {
				select {
				case <-headersOpened:
				default:
					return false
				}
			}
			return backend.execModule == nil || backend.execModule.FrozenBlocksQuiescent()
		}
		// Built from ctx, not from a launch context: the p2p stack has to
		// survive every restart the launch contexts bound.
		caplinNetwork := caplin1.NewNetworkSession(ctx)
		backend.caplinNetwork = caplinNetwork
		backend.caplinLaunchBuilder = func(_ *chain.Config) caplincomp.LaunchFn {
			return func(launchCtx context.Context) error {
				return caplin1.RunCaplinService(launchCtx, executionEngine, caplinConfig, dirs, eth1Getter, backend.downloaderClient, creds, segmentsBuildLimiter, execReady, localBlockTipFn, caplinNetwork)
			}
		}
		launchCaplin := backend.caplinLaunchBuilder(chainConfig)
		backend.caplinErr = make(chan error, 1)
		backend.caplinService = caplincomp.NewCaplinService(ctx, dirs, launchCaplin, shutdownOnFatal(ctxCancel, backend.caplinErr, logger), logger)
		caplinProvider.SetRestarter(backend.caplinService)
		if err := backend.caplinService.Start(ctx); err != nil {
			return nil, fmt.Errorf("caplin service start: %w", err)
		}
		// Start embedded dev validator if configured.
		if caplinConfig.DevValidatorSeed != "" {
			go func() {
				beaconURL := devBeaconURL(caplinConfig.BeaconAPIRouter.Address, caplinConfig.BeaconAPIRouter.Protocol)
				validatorCount := caplinConfig.DevValidatorCount
				if validatorCount == 0 {
					validatorCount = 64
				}
				if devnetBeacon == nil {
					logger.Error("[dev-validator] no devnet beacon config loaded")
					return
				}
				svc, err := devvalidator.NewServiceForRange(beaconURL, caplinConfig.DevValidatorSeed,
					caplinConfig.DevValidatorOffset, validatorCount, devnetBeacon, logger)
				if err != nil {
					logger.Error("[dev-validator] failed to create service", "err", err)
					return
				}
				svc.Start(ctx)
			}()
		}
	}

	if !dbg.NoBackgroundMaintenance() {
		var inv *snapshotinv.Inventory
		if backend.components != nil && backend.components.Storage != nil {
			inv = backend.components.Storage.Inventory
		}
		backend.mergeOp = ops.NewMerge(inv, temporalDb.Debug(), logger)
		// Stop drains this before chainDB.Close(), otherwise the merge
		// goroutine reads Aggregator fields that Close() is writing.
		if err := backend.mergeOp.Start(ctx); err != nil {
			return nil, err
		}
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

	mcpNamespaces := []string{"eth", "erigon", "ots", "txpool", "net", "admin", "debug", "trace"}
	apiCfg := httpRpcCfg
	if config.MCPAddress != "" {
		apiCfg.API = slices.Clone(httpRpcCfg.API)
		for _, ns := range mcpNamespaces {
			if !slices.Contains(apiCfg.API, ns) {
				apiCfg.API = append(apiCfg.API, ns)
			}
		}
	}
	// One APIList call even when MCP widens the namespace set, so the HTTP
	// RPC server and MCP share the BaseApi block/receipt caches instead of
	// each holding their own.
	allAPIs := jsonrpc.APIList(s.sentryCtx, chainKv, s.ethRpcClient, s.txPoolRpcClient, s.miningRpcClient, s.rpcFilters, s.rpcDaemonStateCache, blockReader, &apiCfg, s.engine, s.logger, testingEntry, witnessCache)
	s.apiList = apisForNamespaces(allAPIs, append(slices.Clone(httpRpcCfg.API), "graphql"))

	// Wire the fork controller into the debug API for admin_setHead → fork transitions.
	for i := range s.apiList {
		if dbg, ok := s.apiList[i].Service.(jsonrpc.PrivateDebugAPI); ok {
			if impl, ok := dbg.(*jsonrpc.DebugAPIImpl); ok {
				impl.SetForkController(s)
			}
		}
	}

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

func setupGenesis(db kv.RwDB, config *ethconfig.Config, dirs datadir.Dirs, logger log.Logger, tracer *tracers.Tracer) (*chain.Config, *types.Block, error) {
	var chainConfig *chain.Config
	var genesisBlock *types.Block
	if err := db.Update(context.Background(), func(tx kv.RwTx) error {
		genesisSpec, err := selectGenesis(tx, config)
		if err != nil {
			return err
		}

		chainConfig, genesisBlock, err = genesiswrite.WriteGenesisBlock(tx, genesisSpec, config.Snapshot.ChainName, config.OverrideOsakaTime, config.OverrideAmsterdamTime, config.KeepStoredChainConfig, dirs, logger)
		return err
	}); err != nil {
		if _, ok := errors.AsType[*chain.ConfigCompatError](err); ok {
			// The rejected config is not written, so starting would run this process on a schedule
			// the database contradicts, with no path back to agreement short of a rewind.
			return nil, nil, fmt.Errorf("incompatible chain config: %w", err)
		}
		return nil, nil, err
	}
	if tracer != nil && tracer.Hooks != nil && tracer.Hooks.OnBlockchainInit != nil {
		tracer.Hooks.OnBlockchainInit(chainConfig)
	}
	return chainConfig, genesisBlock, nil
}

// selectGenesis returns an explicit genesis for the writer to validate.
// Otherwise, any stored genesis replaces config.Genesis. If block 0 exists,
// this path returns nil so the writer uses the stored block.
func selectGenesis(tx kv.Tx, config *ethconfig.Config) (*types.Genesis, error) {
	if config.GenesisFromFile {
		return config.Genesis, nil
	}
	storedGenesis, err := rawdb.ReadGenesis(tx)
	if err != nil {
		return nil, err
	}
	if storedGenesis != nil {
		config.Genesis = storedGenesis
	}
	storedHash, err := rawdb.ReadCanonicalHash(tx, 0)
	if err != nil {
		return nil, err
	}
	if storedHash != (common.Hash{}) { // fallback to db content
		return nil, nil
	}
	return config.Genesis, nil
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

func SetUpBlockReader(ctx context.Context, db kv.RwDB, dirs datadir.Dirs, snConfig *ethconfig.Config, chainConfig *chain.Config, logger log.Logger, blockSnapBuildSema *semaphore.Weighted) (*freezeblocks.BlockReader, *blockio.BlockWriter, *blocksnapshots.RoSnapshots, kv.TemporalRwDB, error) {
	snConfig.Snapshot.ChainName = chainConfig.ChainName
	allSnapshots := blocksnapshots.NewRoSnapshots(snConfig.Snapshot, dirs.Snap, logger)
	blockReader := freezeblocks.NewBlockReader(allSnapshots)

	_, knownSnapCfg := snapcfg.KnownCfg(chainConfig.ChainName)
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
			if err := temporalDb.OpenStateSnapshots(ctx); errors.Is(err, version.ErrVersionIsNotSupported) {
				agg.Close()
				allSnapshots.Close()
				return nil, nil, nil, nil, err
			}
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
	// Pause the txpool for the SetHead call so its state-reading
	// goroutines can't race Provider.Unwind's post-commit file swap
	// (nil-decompressor deref at senders.go:220 → domain.dataReader
	// when FinalizeUnwind deletes a file an in-flight coreTx still
	// references).
	if s.txPool != nil {
		s.txPool.Stop()
		defer s.txPool.Resume()
	}
	return s.execModule.SetHead(ctx, targetBlock)
}

// SetFork transitions the node onto a different chain. Verifies the
// caller's UCAN authority against the operator's configured trust
// roots before delegating to fork.Controller. Verification failure
// returns without touching any state.
func (s *Ethereum) SetFork(ctx context.Context, targetChainName, authorityUCAN string) (*rpchelper.SetForkResult, error) {
	if err := s.verifyForkTransitionAuthority(targetChainName, authorityUCAN); err != nil {
		return nil, err
	}
	return forkcomp.New(s).Transition(ctx, targetChainName)
}

// --- fork.Runtime implementation --------------------------------------
// ChainDB(), ChainConfig(), and DataDir() are declared elsewhere on
// *Ethereum for other consumers; the fork.Runtime interface reuses
// them via CurrentChainConfig() below.

// CurrentChainConfig satisfies fork.Runtime.
func (s *Ethereum) CurrentChainConfig() *chain.Config { return s.chainConfig }

// Restartables satisfies fork.Runtime.
func (s *Ethereum) Restartables() map[string]rpchelper.ChainConfigRestartable {
	return s.chainConfigRestartables()
}

// Reconfigurables satisfies fork.Runtime.
func (s *Ethereum) Reconfigurables() map[string]rpchelper.ChainConfigReconfigurable {
	return s.chainConfigReconfigurables()
}

// SwapChainConfig satisfies fork.Runtime.
func (s *Ethereum) SwapChainConfig(target *chain.Config) { s.chainConfig = target }

// ApplyPostSwapHooks satisfies fork.Runtime — runtime-specific fixups
// the captor interfaces don't cover: Downloader chain-identity re-
// derivation, manifest_exchange filter re-installation, Caplin launch
// closure rebind, DB-side chainConfig update + RPC cache invalidation,
// and post-cut sibling trim so the fork datadir survives a subsequent
// --chain=<fork-name> restart.
func (s *Ethereum) ApplyPostSwapHooks(target *chain.Config) {
	s.applyForkDownloaderIdentity(target)
	s.applyForkManifestExchangeFilters(target)
	s.applyForkCaplinLaunchRebind(target)
	s.applyForkChainConfigPersist(target)
	s.applyForkRPCCacheInvalidate()
	s.applyForkTrimPostCutSiblings(target)
	s.applyForkWriteCLArtefacts(target)
	s.applyForkWriteParentCut(target)
}

// applyForkWriteCLArtefacts emits the fork's cl-config and genesis.ssz as one
// pair. Caplin's IsDevnet/HaveInvalidDevnetParams gate refuses to start with
// only one of them, and loads them together, so they are written together.
// No-op for non-fork chains.
func (s *Ethereum) applyForkWriteCLArtefacts(target *chain.Config) {
	if target.Parent == "" {
		return
	}
	var anchor forkexport.ForkCutAnchor
	if target.CLValidatorCount > 0 {
		hash, cutTime, err := s.cutBlockAnchor(target.CutBlock)
		if err != nil {
			s.logger.Warn("[fork] emit CL artefacts skipped", "err", err, "cut_block", target.CutBlock)
			return
		}
		anchor = forkexport.ForkCutAnchor{Hash: hash, Time: cutTime}
	}
	configPath, genesisPath, err := forkexport.WriteForkCLArtefacts(s.config.Dirs.DataDir, target, anchor, s.logger)
	if err != nil {
		s.logger.Warn("[fork] emit CL artefacts skipped", "err", err)
		return
	}
	s.logger.Info("[fork] CL artefacts written",
		"cl_config", configPath, "genesis", genesisPath, "validators", target.CLValidatorCount)
}

// cutBlockAnchor reads the hash and timestamp of the canonical block the fork
// continues from.
func (s *Ethereum) cutBlockAnchor(cutBlock uint64) (common.Hash, uint64, error) {
	var (
		hash common.Hash
		time uint64
	)
	if err := s.chainDB.View(context.Background(), func(tx kv.Tx) error {
		canonicalHash, err := rawdb.ReadCanonicalHash(tx, cutBlock)
		if err != nil {
			return err
		}
		header := rawdb.ReadHeader(tx, canonicalHash, cutBlock)
		if header == nil {
			return fmt.Errorf("no header at block %d hash %x", cutBlock, canonicalHash)
		}
		hash, time = header.Hash(), header.Time
		return nil
	}); err != nil {
		return common.Hash{}, 0, err
	}
	return hash, time, nil
}

// applyForkWriteParentCut emits the fork's parent-cut artefact
// (parent-cut.<fork-name>.json) via the shared in-process capture
// helper. Same struct shape as offline `snapshots fork-from`
// produces; only Source ("in_process" vs "live") + CapturedAt
// differ per the artefact's own documented metadata. No-op for
// non-fork chains.
func (s *Ethereum) applyForkWriteParentCut(target *chain.Config) {
	if target.Parent == "" || target.CutBlock == 0 {
		return
	}
	if s.chainConfig == nil || s.chainConfig.ChainID == nil {
		return
	}
	// Parent chain identity comes from the CURRENT s.chainConfig at
	// the moment of transition — that's the pre-swap parent we're
	// forking FROM. SwapChainConfig runs BEFORE the post-swap hooks
	// so s.chainConfig now == target; we need target.Parent for the
	// parent chain name and read the parent's ChainID via the
	// chainspec registry.
	parentSpec, err := chainspec.ChainSpecByName(target.Parent)
	if err != nil || parentSpec.Config == nil || parentSpec.Config.ChainID == nil {
		s.logger.Warn("[fork] parent chain spec not resolvable; skipping parent-cut emit", "parent", target.Parent, "err", err)
		return
	}
	parentChainID := parentSpec.Config.ChainID.Uint64()

	getHeader := func(cutBlock uint64) (common.Hash, common.Hash, uint64, *big.Int, error) {
		var (
			hash       common.Hash
			parentHash common.Hash
			timestamp  uint64
			difficulty *big.Int
		)
		if err := s.chainDB.View(context.Background(), func(tx kv.Tx) error {
			canonicalHash, herr := rawdb.ReadCanonicalHash(tx, cutBlock)
			if herr != nil {
				return herr
			}
			header := rawdb.ReadHeader(tx, canonicalHash, cutBlock)
			if header == nil {
				return fmt.Errorf("no header at block %d hash %x", cutBlock, canonicalHash)
			}
			hash = header.Hash()
			parentHash = header.ParentHash
			timestamp = header.Time
			difficulty = header.Difficulty.ToBig()
			return nil
		}); err != nil {
			return common.Hash{}, common.Hash{}, 0, nil, err
		}
		return hash, parentHash, timestamp, difficulty, nil
	}

	cut, err := downloader.CaptureParentCutFromLocal(
		target.Parent,
		parentChainID,
		target.CutBlock,
		"", // parent manifest name — leave empty; consumers can fill in from chain.toml if needed
		"",
		getHeader,
	)
	if err != nil {
		s.logger.Warn("[fork] emit parent-cut skipped", "err", err)
		return
	}
	path := filepath.Join(s.config.Dirs.DataDir, downloader.ParentCutFilename(target.ChainName))
	if err := downloader.SaveParentCut(path, cut); err != nil {
		s.logger.Warn("[fork] save parent-cut", "err", err, "path", path)
		return
	}
	s.logger.Info("[fork] parent-cut written", "path", path)
}

func (s *Ethereum) applyForkTrimPostCutSiblings(target *chain.Config) {
	if target.Parent == "" || target.CutBlock == 0 {
		return
	}
	if s.components == nil || s.components.Storage == nil || s.components.Storage.Aggregator == nil {
		return
	}
	stepSize := s.components.Storage.Aggregator.StepSize()
	if stepSize == 0 {
		return
	}
	// Cut txnum → step: the step containing the cut. Files whose
	// ToStep exceeds cutStep cover step cutStep or later, meaning
	// they contain at-cut or post-cut txNums — both classes fail
	// the fork-datadir validator on the next --chain restart.
	var cutTxNum uint64
	if err := s.chainDB.View(context.Background(), func(tx kv.Tx) error {
		v, verr := rawdbv3.TxNums.Max(context.Background(), tx, target.CutBlock)
		if verr != nil {
			return verr
		}
		cutTxNum = v
		return nil
	}); err != nil {
		s.logger.Warn("[fork] cut txnum lookup failed; skipping sibling trim", "err", err)
		return
	}
	cutStep := cutTxNum / stepSize
	removed, err := downloader.TrimPostCutSiblings(s.config.Dirs.Snap, cutStep)
	if err != nil {
		s.logger.Warn("[fork] trim post-cut siblings", "err", err, "removed", removed, "cutStep", cutStep)
		return
	}
	if removed > 0 {
		s.logger.Info("[fork] trimmed post-cut sibling files", "removed", removed, "cutStep", cutStep)
	}
}

// applyForkChainConfigPersist writes the target chain.Config to the
// chaindata DB, keyed on the (stable across fork) genesis hash — so
// rawdb.ReadChainConfig in RPC handlers picks up the fork's rules on
// next read instead of the parent's persisted config.
func (s *Ethereum) applyForkChainConfigPersist(target *chain.Config) {
	if s.chainDB == nil || s.genesisHash == (common.Hash{}) {
		return
	}
	if err := s.chainDB.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteChainConfig(tx, s.genesisHash, target)
	}); err != nil {
		s.logger.Warn("[fork] persist target chain.Config to chaindata failed", "err", err)
	}
}

// applyForkRPCCacheInvalidate clears the BaseAPI atomic chainConfig
// cache on every DebugAPIImpl (which shares the same BaseAPI across
// all RPC services in APIList). Without this, chainConfig() served
// via the RPC keeps returning the pre-swap pointer until process
// restart.
func (s *Ethereum) applyForkRPCCacheInvalidate() {
	for i := range s.apiList {
		if impl, ok := s.apiList[i].Service.(*jsonrpc.DebugAPIImpl); ok {
			impl.BaseAPI.ResetChainConfigCache()
			return
		}
	}
}

// Logger satisfies fork.Runtime.
func (s *Ethereum) Logger() log.Logger { return s.logger }

// BackgroundCtx satisfies fork.Runtime — returns the node's long-
// lived shutdown ctx so components spawned via Start post-swap
// aren't tied to the RPC handler's request ctx.
func (s *Ethereum) BackgroundCtx() context.Context { return s.sentryCtx }

// chainConfigRestartables returns the running captors that implement
// ChainConfigRestartable, keyed by short name so Start ordering can be
// expressed explicitly.
func (s *Ethereum) chainConfigRestartables() map[string]rpchelper.ChainConfigRestartable {
	m := map[string]rpchelper.ChainConfigRestartable{}
	if s.sentryProvider != nil {
		m["sentry"] = s.sentryProvider
	}
	if s.components != nil && s.components.Storage != nil {
		m["storage"] = s.components.Storage
	}
	if s.caplinService != nil {
		m["caplin"] = s.caplinService
	}
	return m
}

// chainConfigReconfigurables returns the captors that implement
// ChainConfigReconfigurable (single-call swap).
func (s *Ethereum) chainConfigReconfigurables() map[string]rpchelper.ChainConfigReconfigurable {
	m := map[string]rpchelper.ChainConfigReconfigurable{}
	if s.txPool != nil {
		m["txpool"] = s.txPool
	}
	if s.components != nil && s.components.Downloader != nil {
		m["downloader"] = s.components.Downloader
	}
	if s.manifestExchange != nil {
		m["manifest_exchange"] = s.manifestExchange
	}
	return m
}

// applyForkDownloaderIdentity re-runs the chain-identity + fork-cut-block
// wiring the bootstrap path performs at backend construction, so the
// running Downloader publishes manifests + accepts peer manifests under
// the target chain's identity after a SetFork transition.
func (s *Ethereum) applyForkDownloaderIdentity(target *chain.Config) {
	if s.components == nil || s.components.Downloader == nil || s.components.Downloader.Downloader == nil {
		return
	}
	if s.genesisBlock == nil {
		return
	}
	dl := s.components.Downloader.Downloader
	genesisFork, forks := downloader.BuildChainIdentity(target, s.genesisHash, s.genesisBlock.Time())
	dl.SetChainIdentity(genesisFork, forks)
	if target.Parent != "" && target.CutBlock > 0 {
		dl.SetForkCutBlock(target.CutBlock, nil)
	}
}

// applyForkCaplinLaunchRebind produces a fresh Caplin LaunchFn bound
// to the target chain.Config and hands it to caplinService via
// SetLaunch, so the next Start after the transition spawns Caplin
// with target-bound arguments. Same-family transitions (fork children
// inheriting parent's CaplinConfig) produce a functionally-equivalent
// closure; the hook exists so cross-family transitions have a
// well-defined seam.
func (s *Ethereum) applyForkCaplinLaunchRebind(target *chain.Config) {
	if s.caplinService == nil || s.caplinLaunchBuilder == nil {
		return
	}
	s.caplinService.SetLaunch(s.caplinLaunchBuilder(target))
}

// applyForkManifestExchangeFilters re-installs the consumer-side
// ForkIDFilter + ForkPostCutValidator closures on manifest_exchange
// against the target chain.Config — manifest_exchange.Reconfigure
// itself is a stub because its chain-config coupling lives entirely
// in these caller-installed closures.
func (s *Ethereum) applyForkManifestExchangeFilters(target *chain.Config) {
	if s.manifestExchange == nil || s.genesisBlock == nil {
		return
	}
	localGenesisFork, _ := downloader.BuildChainIdentity(target, s.genesisHash, s.genesisBlock.Time())
	localH, localT := forkid.GatherForks(target, s.genesisBlock.Time())
	s.manifestExchange.SetForkIDFilter(manifestexchange.BuildForkIDFilter(
		localGenesisFork, s.genesisHash, localH, localT))
	s.manifestExchange.SetForkPostCutValidator(manifestexchange.BuildForkPostCutValidator(target.CutBlock, nil))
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
	// Drain in-flight aggregator build+merge BEFORE anything else in the
	// shutdown sequence starts closing subsystems. A merge interrupted
	// mid-Compress()/accessor-build leaves a partial .kv whose seg header
	// claims more bytes than exist on disk; the next boot's runtime read
	// paths (getLatestFromFile → nextPos) panic on it. See
	// memory/bug3-commitment-kv-corruption-2026-07-30.md. Bounded to 5 min
	// to match modeBBuildQuiescenceTimeout — if merges genuinely can't
	// drain, we log and proceed (better than blocking indefinitely).
	if dbWithAgg, ok := s.chainDB.(interface{ Agg() any }); ok {
		if agg, ok := dbWithAgg.Agg().(interface {
			WaitForBuildAndMergeQuiescence(timeout time.Duration) error
		}); ok {
			if err := agg.WaitForBuildAndMergeQuiescence(5 * time.Minute); err != nil {
				s.logger.Warn("aggregator did not quiesce before shutdown; partial .kv may result", "err", err)
			}
		}
	}

	if s.snapshotTracker != nil {
		_ = s.snapshotTracker.Close()
	}
	// Drain Caplin first so its in-flight goroutines release the CL DB
	// before sentry teardown closes the underlying handles.
	if s.caplinService != nil {
		s.caplinService.Close()
	}
	if s.caplinNetwork != nil {
		s.caplinNetwork.Stop()
	}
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

	if s.mergeOp != nil {
		_ = s.mergeOp.Close()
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

func apisForNamespaces(apis []rpc.API, namespaces []string) []rpc.API {
	out := make([]rpc.API, 0, len(apis))
	for _, api := range apis {
		if slices.Contains(namespaces, api.Namespace) {
			out = append(out, api)
		}
	}
	return out
}

// headerStateRoot answers what state root this node's chain records for a
// block, so a peer's anchor claim can be judged without fetching anything.
// A block this node does not have yet is an error rather than a zero root:
// not knowing must not read as a contradiction.
func (s *Ethereum) headerStateRoot(ctx context.Context) downloader.HeaderStateRootFn {
	return func(blockNum uint64) ([32]byte, error) {
		tx, err := s.chainDB.BeginRo(ctx)
		if err != nil {
			return [32]byte{}, err
		}
		defer tx.Rollback()
		header, err := s.blockReader.HeaderByNumber(ctx, tx, blockNum)
		if err != nil {
			return [32]byte{}, err
		}
		if header == nil {
			return [32]byte{}, fmt.Errorf("no header for block %d", blockNum)
		}
		return header.Root, nil
	}
}

func (s *Ethereum) releaseCutNames(names []string, logger log.Logger) {
	if len(names) == 0 || s.components.Storage == nil {
		return
	}
	inv := s.components.Storage.Inventory
	if inv == nil {
		return
	}
	released := make([]string, 0, len(names))
	for _, name := range names {
		if inv.AbandonRebuild(name) {
			released = append(released, name)
		}
	}
	if len(released) > 0 {
		logger.Info("[storage] refill: these names are free to come from a peer again", "files", released)
		s.components.Storage.Orchestrator.ReleasedForRefetch(released...)
	}
}

// produceRefillRange runs the map over a range an unwind cut back. It is the
// production caller of the backfill producer: everything else asks it for
// progress-to-head, which cannot name a hole below the tip.
func (s *Ethereum) produceRefillRange(ctx context.Context, e flow.RangeRefillNeeded, logger log.Logger) {
	// Removing a file locally claims it as the producer's, and this is that
	// producer. The claim is spent once the attempt is over, however it went:
	// held open it leaves a name nothing holds and nothing may fetch.
	defer s.releaseCutNames(e.Names, logger)

	types := stagedsync.ProducibleTypes(e.Types)
	if len(types) == 0 || e.ToTxNum <= e.FromTxNum {
		return
	}

	txNums := s.blockReader.TxnumReader()
	var fromBlock, toBlock uint64
	if err := s.chainDB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		from, ok, err := txNums.FindBlockNum(ctx, tx, e.FromTxNum)
		if err != nil || !ok {
			return fmt.Errorf("block of txNum %d: %w", e.FromTxNum, err)
		}
		minOfFrom, err := txNums.Min(ctx, tx, from)
		if err != nil {
			return fmt.Errorf("first txNum of block %d: %w", from, err)
		}
		from = stagedsync.RefillFromBlock(from, minOfFrom, e.FromTxNum)
		to, ok, err := txNums.FindBlockNum(ctx, tx, e.ToTxNum-1)
		if err != nil || !ok {
			return fmt.Errorf("block of txNum %d: %w", e.ToTxNum-1, err)
		}
		if from > to {
			return fmt.Errorf("range %d-%d holds no whole block", e.FromTxNum, e.ToTxNum)
		}
		fromBlock, toBlock = from, to
		return nil
	}); err != nil {
		logger.Warn("[storage] refill: cannot place the range in blocks", "err", err)
		return
	}

	logger.Info("[storage] refill: producing the range the unwind cut", "types", types, "fromBlock", fromBlock, "toBlock", toBlock)
	cfg := stagedsync.StageCustomTraceCfg(types, s.chainDB, s.config.Dirs, s.blockReader,
		s.chainConfig, s.engine, s.config.Genesis, s.config.Sync)
	if err := stagedsync.ProduceCustomTraceRange(ctx, cfg, fromBlock, toBlock, logger); err != nil {
		logger.Error("[storage] refill: producing the range failed; the types stay short until it is asked again", "err", err, "types", types)
	}
}

func devBeaconURL(addr, protocol string) string {
	if addr == "" {
		addr = ":5555"
	}
	if host, port, err := net.SplitHostPort(addr); err == nil && host == "" {
		host = "127.0.0.1"
		if protocol == "tcp6" {
			host = "::1"
		}
		addr = net.JoinHostPort(host, port)
	}
	return "http://" + addr
}
