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

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/holiman/uint256"
	"github.com/urfave/cli/v3"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/erigon/node"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/announce"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/ingress"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/post"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	eezrules "github.com/erigontech/erigon/eez/rules"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/witness"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/node/rulesconfig"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/txnprovider/txpool"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// exitDiverged is the exit status of a follower that halted because its
// chain contradicts canonical L1.
const exitDiverged = 3

// exitError carries the exit status of a halted follower; the CLI exits
// with it.
type exitError struct {
	error
	code int
}

func (e exitError) ExitCode() int { return e.code }

// haltError is the error a node exits with after its follower halted.
func haltError(err error) error {
	if errors.Is(err, deriver.ErrDiverged) {
		return exitError{err, exitDiverged}
	}
	return err
}

// setHeadRefusal is why an EEZ node refuses debug_setHead and
// ETHBACKEND.SetHead, which would move the head behind the follower.
const setHeadRefusal = "the EEZ follower is the chain's only driver"

// errTestingAPI rejects the API that builds blocks on a follower's chain.
var errTestingAPI = fmt.Errorf("%w: the testing API builds blocks; the follower must be the chain's only driver", eez.ErrConfig)

// configureFollowerNode keeps the chain under <datadir>/eez.
func configureFollowerNode(cfg *nodecfg.Config) error {
	if slices.Contains(cfg.Http.API, "testing") {
		return errTestingAPI
	}
	cfg.Dirs = eez.Dirs(cfg.Dirs)
	return nil
}

// configureFollowerEth turns off every other driver and source of the
// chain: consensus layer, engine API, head moves on request, txpool and
// snapshot downloader. A node that builds blocks, a sequencer or a composer
// process, keeps the txpool, without blob transactions; it gossips pure-L2
// transactions with its peers unless --txpool.nogossip.
func configureFollowerEth(cfg *ethconfig.Config, builds bool) {
	cfg.InternalCL = false
	cfg.NoEngineAPI = true
	cfg.SetHeadRefusal = setHeadRefusal
	cfg.TxPool.Disable = !builds
	cfg.Snapshot.NoDownloader = true
	if builds {
		cfg.Builder.MaxBlobsPerBlock = new(uint64(0))
		// The pool would never yield a blob transaction to a block without
		// blob gas, yet yield its sender's later ones, which wait on it.
		cfg.TxPool.TotalBlobPoolLimit = 0
	}
}

// allInOneConfigs returns the configuration of the EEZ chain cfg.Chain that
// an all-in-one node runs beside the L1 chain of l1Node and l1Eth: the L1's
// settings under eez.AllInOneDirs, with its own devp2p network
// (configureAllInOneNetwork) and HTTP-RPC port, driven as a follower or a
// block builder (configureFollowerEth), whose txpool is a standalone pool with
// no --txpool.* flag set, without private API, downloader or MCP server, and with
// none of the L1's chain-specific settings.
func allInOneConfigs(ctx context.Context, l1Node *nodecfg.Config, l1Eth *ethconfig.Config, cfg *eez.Config, logger log.Logger) (*nodecfg.Config, *ethconfig.Config, error) {
	if slices.Contains(cfg.HTTPAPI, "testing") {
		return nil, nil, errTestingAPI
	}
	spec, err := chainspec.ChainSpecByName(cfg.Chain)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: --%s: %w", eez.ErrConfig, eez.ChainFlag.Name, err)
	}
	l2, ok := spec.Config.L2.(*config.L2Config)
	if !ok {
		return nil, nil, fmt.Errorf("%w: --%s %s is not an EEZ network", eez.ErrConfig, eez.ChainFlag.Name, cfg.Chain)
	}
	if l2.RollupX != nil && l1Eth.InternalCL && !l1Eth.CaplinConfig.ArchiveBlobs && !l1Eth.CaplinConfig.ImmediateBlobsBackfilling {
		logger.Warn("[eez] since Fulu the L1's consensus layer keeps full blobs only with --caplin.blobs-immediate-backfill or --caplin.blobs-archive, or as a supernode; without them the EEZ chain reads blobs from --eez.l1.blobs and --eez.l1.beacon alone", "chain", cfg.Chain)
	}
	if g := l1Eth.Genesis; g != nil && g.Config.IsL2() {
		return nil, nil, fmt.Errorf("%w: --%s with --%s names the L1 chain, not an EEZ network", eez.ErrConfig, "chain", eez.ChainFlag.Name)
	}

	n := *l1Node
	n.Dirs = eez.AllInOneDirs(l1Node.Dirs)
	n.PrivateApiAddr = ""
	n.Http.Dirs, n.Http.DataDir = n.Dirs, n.Dirs.DataDir
	n.Http.HttpPort, n.Http.WebsocketPort = cfg.HTTPPort, cfg.HTTPPort
	n.Http.HttpURL, n.Http.HttpsURL = "", ""
	n.Http.API = cfg.HTTPAPI
	n.Http.PrivateApiAddr, n.Http.TxPoolApiAddr = "", ""
	n.Http.HttpsServerEnabled, n.Http.GRPCServerEnabled, n.Http.SocketServerEnabled = false, false, false
	n.Http.HttpListener, n.Http.AuthRpcListener = nil, nil

	e := *l1Eth
	e.Dirs = n.Dirs
	e.Genesis = spec.Genesis()
	e.NetworkID = cmp.Or(spec.NetworkID, spec.Config.ChainID.Uint64())
	e.EthDiscoveryURLs = nil
	e.BadBlockHash = common.Hash{}
	e.Snapshot.ChainName = spec.Name
	e.Snapshot.DownloaderAddr = ""
	e.ExternalSnapshotDownloaderAddr = ""
	e.Whitelist = nil
	e.OverrideOsakaTime, e.OverrideAmsterdamTime = nil, nil
	e.TxPool = utils.TxPoolBase(n.Dirs.TxPool, txpoolcfg.DefaultConfig.CommitEvery)
	e.TxPool.MdbxWriteMap = l1Eth.TxPool.MdbxWriteMap
	configureFollowerEth(&e, cfg.Sequencer != nil || cfg.Composer != nil)
	e.Shutter.Enabled = false
	e.Ethstats, e.MCPAddress = "", ""
	e.ExtraAPIs = nil
	e.WarmupKzgCtxOnInit = false
	if err := configureAllInOneNetwork(ctx, &n, &e, cfg, logger); err != nil {
		return nil, nil, err
	}
	n.Http.Snap = e.Snapshot
	return &n, &e, nil
}

// startStandalone registers on n, the node of nodeCfg running an EEZ chain,
// its follower, which reads the L1 node of cfg and syncs from L2 peers
// loopBlockLimit blocks at a time.
func startStandalone(ctx context.Context, n *node.ErigonNode, nodeCfg *nodecfg.Config, cfg *eez.Config, api *eezrpc.API, loopBlockLimit uint, logger log.Logger) (halting, error) {
	reader, err := dialL1(ctx, cfg, nodeCfg.Dirs, logger)
	if err != nil {
		return nil, err
	}
	return startFollower(ctx, n, nodeCfg, n, l1Side{reader: reader}, cfg, api, eez.Dir(nodeCfg.Dirs), loopBlockLimit, logger)
}

// allInOneTracer returns the EEZ chain's own instance of the --vmtrace tracer
// of cmd: tracer hooks keep state that the L1 and EEZ chains, executing
// concurrently, must not share.
func allInOneTracer(cmd *cli.Command) (*tracers.Tracer, error) {
	return debug.SetupTracerCtx(cmd)
}

// startAllInOne creates the EEZ chain of nodeCfg and ethCfg with its
// follower, which reads the L1 chain of l1Node, the node of l1Cfg, and the
// blobs its consensus layer stores in place, and its own --vmtrace tracer of
// cmd, and registers it on l1Node, which then starts it after and stops it
// before the L1 services.
func startAllInOne(ctx context.Context, l1Node *node.ErigonNode, l1Cfg, nodeCfg *nodecfg.Config, ethCfg *ethconfig.Config, cfg *eez.Config, api *eezrpc.API, logger log.Logger, cmd *cli.Command) (halting, error) {
	tracer, err := allInOneTracer(cmd)
	if err != nil {
		return nil, err
	}
	l2Node, err := node.New(ctx, nodeCfg, ethCfg, nil, logger.New("chain", cfg.Chain), tracer)
	if err != nil {
		return nil, err
	}
	var svc halting
	reader, err := localL1(ctx, l1Node.Backend(), l1Cfg.Dirs, logger)
	if err == nil {
		side := l1Side{reader: reader, blobs: caplinBlobs(l1Node.Backend()), node: func() (l1.Node, http.Handler, error) {
			server, forward, err := serveEth(l1Node.Backend().APIs(), &l1Cfg.Http, utils.HTTPApiFlag.Name, logger)
			if err != nil {
				return nil, nil, err
			}
			return l1.NewInProcess(ctx, reader, server, logger), forward, nil
		}}
		svc, err = startFollower(ctx, l2Node, nodeCfg, l1Node, side, cfg, api, nodeCfg.Dirs.DataDir, ethCfg.Sync.LoopBlockLimit, logger)
	}
	if err != nil {
		l2Node.Close()
		return nil, err
	}
	l1Node.RegisterLifecycle(l2Node)
	return svc, nil
}

// localL1 returns the reader of the L1 chain of backend, in the same process.
// Receipt regeneration uses dirs for temporary files.
func localL1(ctx context.Context, backend *eth.Ethereum, dirs datadir.Dirs, logger log.Logger) (*l1.Local, error) {
	db, ok := backend.ChainDB().(kv.TemporalRoDB)
	if !ok {
		return nil, fmt.Errorf("L1 chain database %T is not temporal", backend.ChainDB())
	}
	chainConfig := backend.ChainConfig()
	blockReader, _ := backend.BlockIO()
	engine := rulesconfig.CreateRulesEngineBareBones(ctx, chainConfig, logger)
	gen := receipts.NewGenerator(dirs, blockReader, engine, nil, time.Minute)
	return l1.NewLocal(db, blockReader, gen, engine, chainConfig, backend.Notifications().Events), nil
}

// sentryPeers counts the peers of the sentries of backend.
func sentryPeers(backend *eth.Ethereum) func(context.Context) (uint64, error) {
	return func(ctx context.Context) (uint64, error) {
		var n uint64
		for _, s := range backend.SentryControlServer().Sentries() {
			r, err := s.PeerCount(ctx, &sentryproto.PeerCountRequest{})
			if err != nil {
				return 0, err
			}
			n += r.Count
		}
		return n, nil
	}
}

// halting is a service that can stop the node on its own; Err returns why.
type halting interface{ Err() error }

// firstHalt reports the first error among services that stopped the node.
type firstHalt []halting

func (h firstHalt) Err() error {
	for _, s := range h {
		if err := s.Err(); err != nil {
			return err
		}
	}
	return nil
}

// newSequencer returns the sequencer of the chain of backend, producing on
// f from the backend's txpool; one that halts closes stop.
func newSequencer(ctx context.Context, backend *eth.Ethereum, chain *deriver.ExecChain, f *follower.Follower, stop interface{ Close() }, cfg *eez.SequencerConfig, witnesses sequencer.Witnesses, announcements sequencer.Announcements, composer sequencer.SyncSlotComposer, builder sequencer.BlockBuilder, held func(common.Hash) bool, logger log.Logger) (*sequencer.Service, error) {
	pool := backend.TxPool()
	if pool == nil {
		return nil, errors.New("the sequencer needs the txpool")
	}
	chainConfig := backend.ChainConfig()
	timing := sequencerTiming(chainConfig.L2.(*config.L2Config), cfg)
	budget := daBudget(cfg, timing.K())
	s, err := sequencer.New(chainConfig, sequencer.Config{Timing: timing, FeeRecipient: cfg.FeeRecipient, MaxDepth: cfg.MaxDepth, DABudget: budget, Witnesses: witnesses, Announcements: announcements, Composer: composer, Builder: builder, Held: held, Refused: chain.Refusals().Refuses}, f, pool, logger)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", eez.ErrConfig, err)
	}
	limitPool(pool, budget, held, chain.Refusals())
	genesis, err := chain.HeaderByNumber(ctx, 0)
	if err != nil {
		return nil, err
	}
	halt := func(err error) {
		logger.Crit("[eez] sequencer halted, stopping the node", "err", err)
		go stop.Close()
	}
	return sequencer.NewService(s, sequencer.NewSchedule(timing, genesis.Time), halt, logger), nil
}

// daBudget is the DA budget of a block of a slot of k blocks: a slot must
// settle in one posting within the composer's gas limit.
func daBudget(cfg *eez.SequencerConfig, k uint64) int {
	gas := uint64(sequencer.MaxBatchGas)
	if cfg.Composer != nil {
		gas = cfg.Composer.MaxGas
	}
	return sequencer.DABudget(k, gas)
}

func sequencerTiming(l2 *config.L2Config, cfg *eez.SequencerConfig) sequencer.Timing {
	return sequencer.Timing{
		L1:          time.Duration(l2.L1BlockTime) * time.Second,
		L2:          time.Duration(l2.BlockInterval) * time.Second,
		Proof:       cfg.ProofTime,
		Slack:       cfg.SubmissionSlack,
		ComposeTime: cfg.ComposeTime,
	}
}

// limitPool has pool turn away, from its RPC and its peers alike, and keep
// from its peers what the node refuses in its blocks: a transaction over a
// block's DA budget, the cross-chain transactions held, which only a
// composition includes, and those of the Sync blocks it dropped. The node has
// yet to start the pool, so this applies to the transactions it reloads too.
// held may be nil.
func limitPool(pool *txpool.TxPool, budget int, held func(common.Hash) bool, refusals *deriver.Refusals) {
	pool.SetMaxTxnSize(sequencer.MaxTxnSize(budget))
	pool.SetRefuses(func(hash common.Hash) bool { return held != nil && held(hash) || refusals.Refused(hash) })
}

// registrationTimeout bounds the read of the manager's registration a
// batch's attestations need.
const registrationTimeout = 5 * time.Second

// newSettlement returns the settlement of the blocks of chain, whose
// witnesses are in witnesses, from the derivation state of f, under the
// rollup's engine, through the L1 node node; stop ends it once the sequencer
// has stopped. own is the attester of this node, nil when cfg names none.
func newSettlement(ctx context.Context, chainConfig *chain.Config, engine rules.Engine, cfg *eez.SequencerConfig, node l1.Node, chain *deriver.ExecChain, witnesses *witness.Store, f *follower.Follower, own *attester.Service, logger log.Logger) (s *composer.Settlement, stop func(), err error) {
	c := cfg.Composer
	l2 := chainConfig.L2.(*config.L2Config)
	timing := sequencerTiming(l2, cfg)
	if c.Composes() {
		// With too little time, no rich Sync ticket is issued at any slot.
		if err := timing.CheckSyncComposeTime(); err != nil {
			return nil, nil, fmt.Errorf("%w: --%s, --%s and --%s: %w", eez.ErrConfig, eez.ProofTimeFlag.Name, eez.SubmissionSlackFlag.Name, eez.ComposeTimeFlag.Name, err)
		}
	}
	poster, err := post.New(ctx, c.PosterKey, l2.Registry, c.PriorityFee, c.Builder, node, logger)
	if err != nil {
		return nil, nil, err
	}
	if id := poster.ChainID(); id != l2.L1ChainID {
		return nil, nil, fmt.Errorf("%w: --%s posts to chain %d, not to the L1 %d", eez.ErrConfig, eez.ComposerFlag.Name, id, l2.L1ChainID)
	}
	prover, proofSystems := &prove.Quorum{Grace: prove.DefaultGrace, Logger: logger}, make([]common.Address, 0, len(c.Attesters))
	closeProvers := func() {
		for _, m := range prover.Members {
			_ = m.Client.Close()
		}
	}
	defer func() {
		if err != nil {
			closeProvers()
		}
	}()
	for _, a := range c.Attesters {
		// The key each attestation is checked under is the manager's, read per batch.
		var client *prove.Client
		if a.Own() {
			client = prove.NewInProcess(own.InProcess(), a.Address, common.Hash{})
			logger.Warn("[eez] this node attests the batches it composes: its attester replays and checks them, but is not independent of it",
				"event", "eez.composer.attestation.own_member", "attester", a.Address, "proofSystem", a.ProofSystem)
		} else if client, err = prove.Dial(a.URL, a.Address, common.Hash{}, c.AttestersTLS); err != nil {
			return nil, nil, fmt.Errorf("%w: %w", eez.ErrConfig, err)
		}
		client.Logger = logger.New("proofSystem", a.ProofSystem)
		prover.Members = append(prover.Members, &prove.Member{ProofSystem: a.ProofSystem, Attester: a.Address, Client: client, Own: a.Own()})
		proofSystems = append(proofSystems, a.ProofSystem)
	}
	slices.SortFunc(proofSystems, func(x, y common.Address) int { return x.Cmp(y) })
	prover.Register = func(ctx context.Context) (l1.Registration, error) {
		ctx, cancel := context.WithTimeout(ctx, registrationTimeout)
		defer cancel()
		head, err := node.Head(ctx)
		if err != nil {
			return l1.Registration{}, err
		}
		return l1.ReadRegistration(ctx, node, l2.Registry, l2.RollupID, proofSystems, head.Hash)
	}
	k := timing.K()
	observer := &composer.Observer{Node: node, RollupID: l2.RollupID, EEZ: l2.Registry, Every: 500 * time.Millisecond, Logger: logger}
	if c.Composes() {
		// Inbound entries settle in their triggers, after the posting.
		scanner := l1.NewScanner(node, l2.Registry, l2.RollupID)
		observer.Scan = func(ctx context.Context, block uint64) ([]l1.ScannedBatch, error) {
			batches, _, err := scanner.Scan(ctx, block, block)
			return batches, err
		}
	}
	s = composer.NewSettlement(composer.Config{
		Batcher:   &composer.Batcher{RollupID: l2.RollupID, ProofSystems: proofSystems, Signer: types.LatestSignerForChainID(chainConfig.ChainID)},
		K:         k,
		MaxBlocks: composer.GridCap(c.MaxBlocks, k),
		MaxGas:    c.MaxGas,
		Proof:     timing.Proof,
		Slack:     timing.Slack,

		Poster:         poster.From(),
		ExpectExternal: c.ExpectExternal,
		MaxTxs:         c.MaxTxs,
		L2Config:       chainConfig,
		Engine:         engine,
	}, chain, witnesses, prover, poster, observer,
		f.Settled, func() uint64 { return f.Status().Finalized }, f.HeadTo, logger)
	s.Settlements(f.Deriver().Settling)
	logger.Info("[eez] composer mode", "poster", poster.From(), "attesters", len(c.Attesters), "proofSystems", proofSystems,
		"maxBlocks", composer.GridCap(c.MaxBlocks, k), "maxGas", c.MaxGas, "priorityFee", c.PriorityFee, "maxTxs", c.MaxTxs, "expectExternal", c.ExpectExternal)
	return s, func() {
		s.Close()
		closeProvers()
	}, nil
}

// newComposers returns the composers of the sequencer of chain and the
// compose.v1 server they subscribe to. Their tickets follow the heads signer
// signs; inputs gives the header inputs of the block on a parent.
func newComposers(ctx context.Context, chainConfig *chain.Config, cfg *eez.SequencerConfig, chain *deriver.ExecChain, f *follower.Follower, signer *sequencer.HeadSigner,
	inputs func(*types.Header) deriver.HeaderInputs, logger log.Logger,
) (*compose.Remote, *compose.Server, error) {
	c := cfg.Composer
	l2 := chainConfig.L2.(*config.L2Config)
	timing := sequencerTiming(l2, cfg)
	if c.TicketTimeout >= timing.L2 {
		// A composer that never answers costs every block that long.
		return nil, nil, fmt.Errorf("%w: --%s %s must be below the L2 block time, %s", eez.ErrConfig, eez.ComposeTicketTimeoutFlag.Name, c.TicketTimeout, timing.L2)
	}
	// The node's own composer answers a block ticket without a round trip.
	if err := timing.CheckTicketTimeout(c.TicketTimeout); err != nil && c.ComposeListen != "" {
		logger.Warn("[eez] the ticket timeout can leave a rich Sync ticket no time", "event", "eez.sequencer.timing.ticket_timeout_over_compose_time",
			"flags", "--"+eez.ComposeTicketTimeoutFlag.Name+", --"+eez.ComposeTimeFlag.Name, "err", err)
	}
	link, err := composeConfig(ctx, chainConfig, chain)
	if err != nil {
		return nil, nil, err
	}
	composers := compose.NewRemote(compose.RemoteConfig{
		RollupID: l2.RollupID, Timeout: c.TicketTimeout, Inputs: inputs, Refused: chain.Refusals().Refuses,
		DABudget: daBudget(cfg, timing.K()),
		Import: func(ctx context.Context, block *types.Block) error {
			// Its witness is recorded once the sequencer commits it.
			return f.Import(ctx, block, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
		},
		Header: func(ctx context.Context, n uint64) (*types.Header, error) {
			h, err := chain.HeaderByNumber(ctx, n)
			if err == nil && h == nil {
				err = fmt.Errorf("no canonical block %d", n)
			}
			return h, err
		},
		L1ChainID: l2.L1ChainID, L2ChainID: link.L2ChainID,
	}, logger)
	return composers, compose.NewServer(link, signer.Address(), signer, chain, composers, logger), nil
}

// composeConfig returns the compose.v1 configuration of the chain of
// chainConfig, whose genesis chain stores: what a sequencer and its
// composer processes must agree on.
func composeConfig(ctx context.Context, chainConfig *chain.Config, chain *deriver.ExecChain) (compose.Config, error) {
	genesis, err := chain.HeaderByNumber(ctx, 0)
	if err != nil {
		return compose.Config{}, err
	}
	if genesis == nil {
		return compose.Config{}, errors.New("no genesis block")
	}
	l2 := chainConfig.L2.(*config.L2Config)
	return compose.Config{
		RollupID: l2.RollupID, L2ChainID: chainConfig.ChainID.Uint64(), GenesisHash: genesis.Hash(), Registry: l2.Registry, EEZL2: protocol.EEZL2Address,
		L1BlockTimeMs: l2.L1BlockTime * 1000, L2BlockTimeMs: l2.BlockInterval * 1000,
		ChainSpecDigest: compose.ChainSpecDigest(genesis.Hash(), chainConfig), BlockRulesVersion: compose.BlockRulesVersion, FeeCollector: chainConfig.FeeCollector,
	}, nil
}

// composeServer serves compose.v1 at addr.
type composeServer struct {
	addr      string
	grpc      *grpc.Server
	mutualTLS bool
	logger    log.Logger
}

// newComposeServer returns the listener of c on which server serves composer
// processes.
func newComposeServer(c *eez.ComposerConfig, server *compose.Server, logger log.Logger) *composeServer {
	if host, _, err := net.SplitHostPort(c.ComposeListen); err == nil && c.ComposeTLS == nil {
		if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
			logger.Warn("[eez] compose.v1 listens beyond loopback in plaintext: a composer process proves nothing but its secret", "event", "eez.sequencer.compose.not_loopback",
				"addr", c.ComposeListen)
		}
	}
	return &composeServer{addr: c.ComposeListen, grpc: server.GRPC(c.ComposeTLS), mutualTLS: c.ComposeTLS != nil, logger: logger}
}

func (s *composeServer) Start() error {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.addr)
	if err != nil {
		return err
	}
	go func() {
		if err := s.grpc.Serve(ln); err != nil {
			s.logger.Error("[eez] compose.v1 server stopped", "err", err)
		}
	}()
	s.logger.Info("[eez] compose.v1 listening for composers", "event", "eez.sequencer.compose.listening", "addr", ln.Addr(), "mutualTLS", s.mutualTLS)
	return nil
}

func (s *composeServer) Stop() error {
	s.grpc.Stop()
	return nil
}

// newHeldPool returns an empty pool of cross-chain transactions on chain.
func newHeldPool(ctx context.Context, chain *deriver.ExecChain, logger log.Logger) *composer.HeldPool {
	return composer.NewHeldPool(func(n uint64) (common.Hash, bool, error) { return chain.CanonicalHash(ctx, n) }, logger)
}

// newComposer returns the composer of the transactions pool holds on the
// Sync blocks of the header inputs inputs gives, under the rollup's engine,
// and the fronts of c taking them: the L1 front, whose transactions call
// into the chain, and the L2 front, whose call L1. It reads L1 from node, whose
// requests l1RPC forwards, and the chain, for its front, from l2Node where c
// names no node of it. It drops from pool what settled for good after each value
// on l1Moved, sent once L1 has a new block, until stop, once nothing composes
// any more. prefixes is composer.CrossChain's.
func newComposer(ctx context.Context, chainConfig *chain.Config, engine rules.Engine, c eez.Fronts, node l1.Node, l1RPC http.Handler, l2Node localNode, inputs func(*types.Header) deriver.HeaderInputs, f *follower.Follower, l2chain *deriver.ExecChain, pool *composer.HeldPool, l1Moved <-chan struct{}, prefixes bool, logger log.Logger) (comp *composer.Composer, fronts []front, stop func(), err error) {
	l2 := chainConfig.L2.(*config.L2Config)
	l1Config := l1.ChainConfig(l2.L1ChainID)
	// A ticket's budget names the proof systems a window is priced for.
	batcher := &composer.Batcher{RollupID: l2.RollupID, Signer: types.LatestSignerForChainID(chainConfig.ChainID)}
	comp = composer.NewComposer(batcher, l2chain, &composer.CrossChain{
		Pool: pool, L1: node, L1Config: l1Config, Manager: l2.Registry,
		L1Head: node.Head,
		L1Hash: func(ctx context.Context, n uint64) (common.Hash, error) {
			h, err := node.HeaderByNumber(ctx, n)
			if err != nil {
				return common.Hash{}, err
			}
			return h.Hash, nil
		},
		L2: func(ctx context.Context, parent *types.Header, read func(composer.PreState) error) error {
			return l2chain.ViewPreState(ctx, parent, func(r state.StateReader, headers rules.ChainHeaderReader, blockHash func(uint64) (common.Hash, error)) error {
				return read(composer.PreState{Reader: r, Headers: headers, BlockHash: blockHash})
			})
		},
		L2Nonces: l2chain.Nonces,
		Header: func(parent *types.Header, headers rules.ChainHeaderReader) (*types.Header, error) {
			return composer.SyncHeader(chainConfig, engine, headers, parent, inputs(parent))
		},
		Assemble: func(ctx context.Context, parent *types.Header, txs []types.Transaction) (*types.BlockWithReceipts, error) {
			return f.Assemble(ctx, inputs(parent), txs)
		},
		Prefixes: prefixes,
		L2Config: chainConfig, Engine: engine,
		Sync: protocol.SyncTxContext{ChainID: chainConfig.ChainID.Uint64(), RollupID: l2.RollupID, EEZL2: protocol.EEZL2Address},
		Escrow: func(ctx context.Context, block common.Hash) (*uint256.Int, error) {
			return l1.Escrow(ctx, node, l2.Registry, l2.RollupID, block)
		},
	}, logger)
	info, err := ingress.Info(l2.Registry, protocol.EEZL2Address, l2.L1ChainID, chainConfig.ChainID.Uint64(), version.VersionWithCommit(version.GitCommit))
	if err != nil {
		return nil, nil, nil, err
	}
	if c.L1Front != "" {
		fronts = append(fronts, front{name: "L1", addr: c.L1Front, Front: &ingress.Front{
			Direction: composer.Inbound, ChainID: l2.L1ChainID, Pool: pool, Source: node, Upstream: l1RPC, Info: info, Logger: logger,
			GasCap: gasCap(ctx, node, l1Config),
		}})
	}
	if c.L2Front != "" {
		node, l2RPC, err := l2Node.dial(ctx, c.L2RPC, logger)
		if err != nil {
			return nil, nil, nil, err
		}
		fronts = append(fronts, front{name: "L2", addr: c.L2Front, close: node.Close, Front: &ingress.Front{
			Direction: composer.Outbound, ChainID: chainConfig.ChainID.Uint64(), Pool: pool, Source: node, Upstream: l2RPC, Info: info, Logger: logger,
			GasCap: gasCap(ctx, node, chainConfig),
		}})
	}
	sctx, cancel := context.WithCancel(ctx)
	var sweeping sync.WaitGroup
	sweeping.Go(func() {
		comp.SweepFinal(sctx, l1Moved, func() (uint64, uint64) {
			st := f.Status()
			return st.L1Finalized, st.Finalized
		})
	})
	return comp, fronts, func() {
		cancel()
		sweeping.Wait()
	}, nil
}

// gasCap returns the EIP-7825 transaction gas limit of the chain of config,
// whose head node reads.
func gasCap(ctx context.Context, node l1.ChainReader, config *chain.Config) func() (uint64, bool, error) {
	return func() (uint64, bool, error) {
		head, err := node.Head(ctx)
		if err != nil {
			return 0, false, err
		}
		return params.MaxTxnGasLimit, config.IsOsaka(head.Time), nil
	}
}

// newHeadSigner returns the signer of the heads of the chain of chainConfig,
// whose blocks it reads from blocks and whose envelopes publisher, when set,
// gossips; nil without a key, when the sequencer signs nothing.
func newHeadSigner(cfg *eez.SequencerConfig, chainConfig *chain.Config, blocks sequencer.HeadBlocks, publisher sequencer.Publisher, logger log.Logger) (*sequencer.HeadSigner, error) {
	if cfg.Key == nil {
		logger.Warn("[eez] sequencer signs no heads: --"+eez.SequencerKeyFileFlag.Name+" is not set", "event", "eez.node.head_signer.disabled")
		return nil, nil
	}
	domain, err := headDomain(chainConfig)
	if err != nil {
		return nil, err
	}
	s, err := sequencer.NewHeadSigner(sequencer.SignerConfig{Key: cfg.Key, Domain: domain, Blocks: blocks, Publisher: publisher}, logger)
	if err != nil {
		return nil, err
	}
	logger.Info("[eez] sequencer signs its heads", "signer", s.Address(), "publish", publisher != nil)
	return s, nil
}

// newTicketSigner returns the signer of the heads that the tickets to the
// composer of c in this process follow where the sequencer signs none: under
// a key of this run alone, as no other process takes them.
func newTicketSigner(c *eez.ComposerConfig, chainConfig *chain.Config, blocks sequencer.HeadBlocks, logger log.Logger) (*sequencer.HeadSigner, error) {
	if c.ComposeListen != "" {
		return nil, fmt.Errorf("%w: --%s serves the heads the sequencer signs, which this rule set's sequencer does not sign", eez.ErrConfig, eez.ComposeListenFlag.Name)
	}
	domain, err := headDomain(chainConfig)
	if err != nil {
		return nil, err
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		return nil, err
	}
	return sequencer.NewHeadSigner(sequencer.SignerConfig{Key: key, Domain: domain, Blocks: blocks}, logger.New("for", "the composer in this process"))
}

// announces reports whether the chain of chainConfig has App. D.6
// unsafe-block announcements. Only there does the sequencer's key sign them,
// and there it signs no heads, so that it never signs two schemes.
func announces(chainConfig *chain.Config) bool {
	l2, ok := chainConfig.L2.(*config.L2Config)
	return ok && config.Announces(l2.RuleSet())
}

// front is a cross-chain front of the composer, served at addr.
type front struct {
	*ingress.Front
	name, addr string
	// close, when set, releases the front's source chain client.
	close func()
}

// frontServer serves a cross-chain front.
type frontServer struct {
	srv    *http.Server
	front  front
	logger log.Logger
}

// newFrontServer serves f at its address with the timeouts of the node's
// RPC listener: a request's body read is bounded, not only its headers.
func newFrontServer(f front, logger log.Logger) *frontServer {
	t := rpccfg.DefaultHTTPTimeouts
	return &frontServer{srv: &http.Server{
		Addr: f.addr, Handler: f.Front, ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout: t.ReadTimeout, WriteTimeout: t.WriteTimeout, IdleTimeout: t.IdleTimeout,
	}, front: f, logger: logger}
}

func (f *frontServer) Start() error {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", f.srv.Addr)
	if err != nil {
		return err
	}
	go func() {
		if err := f.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			f.logger.Error("[eez] cross-chain front stopped", "front", f.front.name, "err", err)
		}
	}()
	f.logger.Info("[eez] cross-chain front listening", "front", f.front.name, "addr", ln.Addr())
	return nil
}

func (f *frontServer) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := f.srv.Shutdown(ctx)
	if f.front.close != nil {
		f.front.close()
	}
	return err
}

// onStop is a lifecycle that runs f when stopped; a pointer, as the node
// compares the lifecycles it registers and funcs do not compare.
type onStop struct{ f func() }

func (*onStop) Start() error  { return nil }
func (s *onStop) Stop() error { s.f(); return nil }

// dialL1 connects to the L1 node of cfg.
func dialL1(ctx context.Context, cfg *eez.Config, dirs datadir.Dirs, logger log.Logger) (l1.ChainReader, error) {
	if cfg.L1KV != "" {
		return l1.DialRemote(ctx, cfg.L1KV, dirs, logger)
	}
	return l1.DialRPC(ctx, cfg.L1RPC, logger)
}

// blobSources returns the blob source of the follower of cfg: the
// directory of --eez.l1.blobs, then local, the L1's consensus layer in this
// process, then the beacon API of --eez.l1.beacon, each when set; nil with
// none.
func blobSources(cfg *eez.Config, local l1.BeaconStore) l1.BlobSource {
	var src l1.BlobSource
	if cfg.L1Beacon != "" {
		src = l1.NewBeacon(cfg.L1Beacon)
	}
	if local != nil {
		src = l1.NewLocalBeacon(local, src)
	}
	if cfg.L1Blobs != "" {
		src = l1.NewBlobDir(cfg.L1Blobs, src)
	}
	return src
}

// caplinBlobs returns the blob store of the consensus layer embedded in
// backend, nil without one.
func caplinBlobs(backend *eth.Ethereum) l1.BeaconStore {
	if r := backend.CaplinBlobs(); r != nil {
		return r
	}
	return nil
}

// startFollower registers on n, the node of nodeCfg, the follower of its EEZ
// chain, reading L1 through side and keeping its stores in dir, and its
// sequencer when cfg has one, whose witnesses api serves where nodeCfg's
// HTTP-RPC has the debug API. Where the rule set has App. D.6 announcements, api serves those the
// sequencer signs, or those the follower takes from the sequencer it follows.
// When the follower or the sequencer halts on its own it closes stop, the node
// whose exit ends the process.
func startFollower(ctx context.Context, n *node.ErigonNode, nodeCfg *nodecfg.Config, stop interface{ Close() }, side l1Side, cfg *eez.Config, api *eezrpc.API, dir string, loopBlockLimit uint, logger log.Logger) (_ halting, err error) {
	backend, dirs := n.Backend(), nodeCfg.Dirs
	chainConfig := backend.ChainConfig()
	if err := cfg.L2.Check(chainConfig); err != nil {
		return nil, err
	}
	l1Only, err := cfg.L1Only(chainConfig)
	if err != nil {
		return nil, err
	}
	if err := cfg.CheckChain(chainConfig); err != nil {
		return nil, err
	}
	db, ok := backend.ChainDB().(kv.TemporalRwDB)
	if !ok {
		return nil, fmt.Errorf("chain database %T is not temporal", backend.ChainDB())
	}
	engine, err := eezrules.New(chainConfig)
	if err != nil {
		return nil, err
	}
	blockReader, _ := backend.BlockIO()
	chain := deriver.NewExecChain(backend.ExecutionModule(), db, blockReader,
		receipts.NewGenerator(dirs, blockReader, engine, nil, time.Minute), chainConfig)
	fc := follower.DefaultConfig
	fc.Dir, fc.Poll, fc.ReorgDepth, fc.LogChunk = dir, cfg.L1Poll, cfg.L1ReorgDepth, cfg.L1LogChunk
	fc.Blobs = blobSources(cfg, side.blobs)
	if cfg.SequencerRPC != "" {
		if fc.Sequencer, err = follower.DialSequencer(ctx, cfg.SequencerRPC, logger); err != nil {
			return nil, err
		}
	}
	fc.PeerCount = sentryPeers(backend)
	fetcher := follower.NewFetcher(backend.BackwardBlockDownloader(), fc.PeerCount, chain, logger)
	if !l1Only {
		fc.Peers = fetcher
		fc.LoopBlockLimit = uint64(loopBlockLimit)
	}
	l2Node := func() (l1.Node, http.Handler, error) {
		flag := utils.HTTPApiFlag.Name
		if cfg.AllInOne() {
			flag = eez.HTTPAPIFlag.Name
		}
		server, forward, err := serveEth(backend.APIs(), &nodeCfg.Http, flag, logger)
		if err != nil {
			return nil, nil, err
		}
		return l1.DialInProc(ctx, server, logger), forward, nil
	}
	// process is the composer of another node's sequencer, or of this one's.
	var process *compose.Process
	var witnesses *witness.Store
	var announcements *announce.Store
	var stopSettlement, stopComposer func()
	// l1Node is the L1 node the chain settles and composes through, l1RPC what
	// its L1 front forwards to.
	var l1Node l1.Node
	var l1RPC http.Handler
	closeStores := func() {
		if witnesses != nil {
			witnesses.Close()
		}
		if announcements != nil {
			announcements.Close()
		}
	}
	defer func() {
		if err == nil {
			return
		}
		if stopComposer != nil {
			stopComposer()
		}
		if process != nil {
			_ = process.Client().Close()
		}
		if stopSettlement != nil {
			stopSettlement()
		}
		if l1Node != nil {
			l1Node.Close()
		}
		closeStores()
	}()
	if url, ok := composerL1(cfg); ok {
		if l1Node, l1RPC, err = side.node.dial(ctx, url, logger); err != nil {
			return nil, err
		}
	}
	if cfg.Composer != nil {
		if process, err = dialSequencer(ctx, chainConfig, chain, cfg.Composer, *cfg.SequencerAddress, &fc, stop, logger); err != nil {
			return nil, err
		}
	}
	var publisher sequencer.Publisher
	if cfg.P2PListen != nil {
		o, err := startOverlay(n, cfg, chainConfig, logger)
		if err != nil {
			return nil, err
		}
		fc.OverlayPeerCount = o.Peers
		if cfg.Sequencer == nil {
			fc.Heads, fc.Fetcher = o.Heads(), fetcher
		} else {
			// The sequencer writes its own head: no signed head moves it.
			publisher = o
		}
	}
	var seq *sequencer.Service
	var signer *sequencer.HeadSigner
	var fronts []front
	l1Moved := make(chan struct{}, 1)
	if cfg.Sequencer != nil || process != nil {
		// Run hands heads only once started, after seq is set.
		fc.OnHead = func(h l1.Header, derived bool) {
			// Boot is over: the fronts may hold transactions for the slots.
			for _, f := range fronts {
				f.Ready()
			}
			select {
			case l1Moved <- struct{}{}:
			default:
			}
			if seq != nil {
				seq.Head(h, derived)
			}
		}
	}
	if cfg.Sequencer != nil {
		fc.DropUnsettledTail = cfg.Sequencer.Composer != nil
		if !announces(chainConfig) {
			if signer, err = newHeadSigner(cfg.Sequencer, chainConfig, chain, publisher, logger); err != nil {
				return nil, err
			}
		}
		if c := cfg.Sequencer.Composer; signer == nil && c != nil && c.Composes() {
			if signer, err = newTicketSigner(c, chainConfig, chain, logger); err != nil {
				return nil, err
			}
		}
		if signer != nil {
			fc.OnL2Head = func(head common.Hash) {
				signer.Moved(head)
				if process != nil {
					process.Moved(head)
				}
			}
		}
	}
	// Those the sequencer signs, or those the follower takes with its blocks.
	if announces(chainConfig) && (cfg.SequencerRPC != "" || (cfg.Sequencer != nil && cfg.Sequencer.Key != nil)) {
		if announcements, err = announce.Open(ctx, dir, logger); err != nil {
			return nil, err
		}
		fc.Announcements = announcements
	}
	f, err := follower.New(side.reader, chain, chainConfig, fc, logger)
	if err != nil {
		return nil, err
	}
	if c := cfg.Composer; c != nil {
		held := newHeldPool(ctx, chain, logger)
		var comp *composer.Composer
		if fronts, comp, stopComposer, err = buildProcess(ctx, process, chainConfig, engine, c, l1Node, l1RPC, l2Node, backend, held, chain, f, l1Moved, logger); err != nil {
			return nil, err
		}
		api.AttachComposer(comp, process.Client())
		limitPool(backend.TxPool(), processBudget(chainConfig.L2.(*config.L2Config), c), held.Holds, chain.Refusals())
		logger.Info("[eez] composer process mode", "sequencer", c.Sequencer, "mutualTLS", c.SequencerTLS != nil, "instance", process.Client().Instance(), "name", c.Name,
			"feeRecipient", c.FeeRecipient, "maxGas", c.MaxGas, "l1Front", c.L1Front, "l2Front", c.L2Front)
	}
	var composeSrv *composeServer
	if cfg.Sequencer != nil {
		if witnesses, err = witness.Open(ctx, dir, logger); err != nil {
			return nil, err
		}
		capture := witness.NewCapture(jsonrpc.NewHeadWitnesses(db, blockReader, engine), witnesses, func() uint64 { return f.Status().Finalized })
		var announcer sequencer.Announcements
		if key := cfg.Sequencer.Key; key != nil && announcements != nil {
			a := announce.NewSigner(key, chainConfig.ChainID, announcements, f, func() uint64 { return f.Status().Finalized }, logger)
			announcer = a
			logger.Info("[eez] sequencer signs unsafe-block announcements", "signer", a.Address())
		} else if announces(chainConfig) {
			logger.Warn("[eez] sequencer signs no unsafe-block announcements: --"+eez.SequencerKeyFileFlag.Name+" is not set", "event", "eez.node.announcer.disabled")
		}
		var settlement *composer.Settlement
		var slots sequencer.SyncSlotComposer
		var builder sequencer.BlockBuilder
		var held func(common.Hash) bool
		if c := cfg.Sequencer.Composer; c != nil {
			var own *attester.Service
			if c.OwnAttester != nil {
				if own, err = newAttester(ctx, chainConfig, c.OwnAttester, l1Node, logger); err != nil {
					return nil, err
				}
				api.AttachAttester(own)
			}
			if settlement, stopSettlement, err = newSettlement(ctx, chainConfig, engine, cfg.Sequencer, l1Node, chain, witnesses, f, own, logger); err != nil {
				return nil, err
			}
			slots = settlement
			api.AttachSettlement(settlement)
			capture.OnRecorded(settlement.Prevalidate)
			settlement.ImportWith(func(ctx context.Context, block *types.Block) error {
				return f.Import(ctx, block, func(blockTx kv.TemporalTx, parentState kv.TemporalGetter) error {
					return capture.RecordValidated(ctx, blockTx, parentState, block.Header())
				})
			})
			if c.Composes() {
				inputs := func(parent *types.Header) deriver.HeaderInputs { return seq.Sequencer().Inputs(parent) }
				composers, server, err := newComposers(ctx, chainConfig, cfg.Sequencer, chain, f, signer, inputs, logger)
				if err != nil {
					return nil, err
				}
				builder = composers
				settlement.ComposeWith(composers)
				if c.ComposeListen != "" {
					composeSrv = newComposeServer(c, server, logger)
				}
				if c.Takes() {
					pool := newHeldPool(ctx, chain, logger)
					held = pool.Holds
					process = compose.NewProcess(compose.NewLocalClient(server, "in-process", logger), 0, func(error) { go stop.Close() }, logger)
					own := &eez.ComposerProcessConfig{Fronts: c.Fronts, FeeRecipient: cfg.Sequencer.FeeRecipient, MaxGas: c.MaxGas}
					var comp *composer.Composer
					if fronts, comp, stopComposer, err = buildProcess(ctx, process, chainConfig, engine, own, l1Node, l1RPC, l2Node, backend, pool, chain, f, l1Moved, logger); err != nil {
						return nil, err
					}
					api.AttachComposer(comp, nil)
				}
			}
		}
		if seq, err = newSequencer(ctx, backend, chain, f, stop, cfg.Sequencer, capture, announcer, slots, builder, held, logger); err != nil {
			return nil, err
		}
		if builder != nil {
			settlement.Recover(seq.Sequencer().Substitute)
		}
		if slices.Contains(nodeCfg.Http.API, "debug") {
			api.AttachWitnesses(witnesses)
		}
	}
	if announcements != nil {
		api.AttachAnnouncements(announcements)
	}
	api.Attach(f)
	if seq != nil {
		api.AttachSequencer(seq.Sequencer())
	}
	svc := follower.NewService(f, func(err error) {
		logger.Crit("[eez] follower halted, stopping the node", "err", err)
		go stop.Close()
	})
	// Lifecycles stop in reverse: the sequencer, the follower, the signer of
	// its heads, then the stores they write.
	if witnesses != nil || announcements != nil {
		n.RegisterLifecycle(&onStop{closeStores})
	}
	if l1Node != nil {
		// Stops after its users below.
		n.RegisterLifecycle(&onStop{l1Node.Close})
	}
	if stopSettlement != nil {
		// Stops after the sequencer, which hands it the Sync blocks, and
		// before the witness store it proves from.
		n.RegisterLifecycle(&onStop{stopSettlement})
	}
	if process != nil {
		// Stops after the fronts and the composer, its users.
		n.RegisterLifecycle(&onStop{stopComposer})
	}
	for _, f := range fronts {
		n.RegisterLifecycle(newFrontServer(f, logger))
	}
	if composeSrv != nil {
		// Stops before the settlement, whose blocks its composers answer.
		n.RegisterLifecycle(composeSrv)
	}
	if cfg.Sequencer != nil && cfg.Sequencer.Composer != nil {
		if c := cfg.Sequencer.Composer; c.OwnAttester != nil && c.OwnAttester.Endpoint != nil {
			n.RegisterLifecycle(newAttesterServer(ctx, chainConfig, c.OwnAttester, l1Node, api, logger))
		}
	}
	if signer != nil {
		// Stops after the follower, the writer of the heads it signs, and
		// before the overlay, whose stop ends a publication in flight.
		n.RegisterLifecycle(signer)
	}
	n.RegisterLifecycle(svc)
	if process != nil {
		// Stops before the follower, whose head it builds on.
		n.RegisterLifecycle(process)
	}
	if seq != nil {
		n.RegisterLifecycle(seq)
		logger.Info("[eez] sequencer mode", "feeRecipient", cfg.Sequencer.FeeRecipient, "proofTime", cfg.Sequencer.ProofTime,
			"submissionSlack", cfg.Sequencer.SubmissionSlack, "composeTime", cfg.Sequencer.ComposeTime, "maxDepth", cfg.Sequencer.MaxDepth)
	}
	logger.Info("[eez] follower mode", "chaindata", dirs.Chaindata, "l1", l1Source(cfg), "l1Only", l1Only)
	halts := firstHalt{svc}
	if seq != nil {
		halts = append(halts, seq)
	}
	if process != nil {
		halts = append(halts, process)
	}
	return halts, nil
}

// composerL1 returns the URL of the L1 node that the composer of cfg, when it
// has one, settles or composes through: none for the L1 chain of this process.
func composerL1(cfg *eez.Config) (url string, ok bool) {
	switch {
	case cfg.Composer != nil:
		return cfg.Composer.L1, true
	case cfg.Sequencer != nil && cfg.Sequencer.Composer != nil:
		return cfg.Sequencer.Composer.L1, true
	}
	return "", false
}

// l1Source names the L1 source of cfg in the log: an RPC endpoint by its
// scheme and host, as its path or query may carry an API key.
func l1Source(cfg *eez.Config) string {
	switch {
	case cfg.AllInOne():
		return "in-process"
	case cfg.L1RPC != "":
		return l1.RedactURL(cfg.L1RPC)
	}
	return cfg.L1KV
}
