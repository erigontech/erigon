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

package execmoduletester

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/cenkalti/backoff/v4"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/generics"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester/txpoolwait"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/tests/chaos_monkey"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	debugtracer "github.com/erigontech/erigon/execution/tracing/tracers/debug"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/components/storage"
	snapshotpkg "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p/sentry"
	"github.com/erigontech/erigon/p2p/sentry/sentry_multi_client"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/txnprovider/txpool"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// RejectingHeaderEngine rejects the header with RejectedHash. The default error
// is rules.ErrInvalidBlock. Set Resume to delay the rejection.
type RejectingHeaderEngine struct {
	rules.Engine
	RejectedHash common.Hash
	Err          error
	Resume       <-chan struct{}
}

func (e *RejectingHeaderEngine) VerifyHeader(chain rules.ChainHeaderReader, header *types.Header, seal bool) error {
	if header.Hash() != e.RejectedHash {
		return e.Engine.VerifyHeader(chain, header, seal)
	}
	if e.Resume != nil {
		<-e.Resume
	}
	if e.Err != nil {
		return e.Err
	}
	return rules.ErrInvalidBlock
}

type StateChangesClient interface {
	StateChanges(ctx context.Context, in *remoteproto.StateChangeRequest, opts ...grpc.CallOption) (remoteproto.KV_StateChangesClient, error)
}

// ExecModuleTester aims to construct all parts necessary to test the PoS GRPC API of our EthereumExecModule.
type ExecModuleTester struct {
	sentryproto.UnimplementedSentryServer
	Ctx                  context.Context
	Cancel               context.CancelFunc
	Log                  log.Logger
	tb                   testing.TB
	DB                   kv.TemporalRwDB
	Dirs                 datadir.Dirs
	Engine               rules.Engine
	ChainConfig          *chain.Config
	Sync                 *stagedsync.Sync
	MiningSync           *stagedsync.Sync
	PendingBlocks        chan *types.Block
	MinedBlocks          chan *types.BlockWithReceipts
	sentriesClient       *sentry_multi_client.MultiClient
	Key                  *ecdsa.PrivateKey
	Genesis              *types.Block
	SentryClient         direct.SentryClient
	PeerId               *typesproto.H512
	streams              map[sentryproto.MessageId][]sentryproto.Sentry_MessagesServer
	sentMessagesMu       sync.Mutex
	sentMessages         []*sentryproto.OutboundMessageData
	StreamWg             sync.WaitGroup
	ReceiveWg            sync.WaitGroup
	Address              common.Address
	ForkValidator        *execmodule.ForkValidator
	ExecModule           *execmodule.ExecModule
	ReadAheader          *exec.BlockReadAheader
	BlockBuilder         *builder.Builder
	StateCache           *execmodule.Cache
	retirementStart      chan bool
	retirementDone       chan struct{}
	stateRetirementStart chan bool
	stateRetirementDone  chan struct{}
	// adminUnwindInventory is the *snapshot.Inventory pointer the
	// admin-unwind Provider observes. Populated lazily via
	// RescanAdminUnwindInventory() after blocks execute.
	adminUnwindInventory *snapshotpkg.Inventory
	adminUnwindSnapDir   string
	// AdminUnwindProvider is the storage.Provider wired as the
	// admin-unwind Unwinder when WithAdminUnwindWired() is set.
	AdminUnwindProvider *storage.Provider
	//nolint:unused // retained for parity with the production tester
	retirementWg sync.WaitGroup

	Notifications      *shards.Notifications
	stateChangesClient StateChangesClient

	// TxPool
	TxPool           *txpool.TxPool
	TxPoolGrpcServer txpoolproto.TxpoolServer

	HistoryV3      bool
	cfg            ethconfig.Config
	BlockSnapshots *blocksnapshots.RoSnapshots
	blockRetire    dbservices.BlockRetire
	BlockReader    dbservices.FullBlockReader
	ReceiptsReader *receipts.Generator
	posStagedSync  *stagedsync.Sync
	bgComponentsEg errgroup.Group
}

func (emt *ExecModuleTester) Close() {
	emt.Cancel()
	err := emt.bgComponentsEg.Wait()
	if emt.blockRetire != nil {
		emt.blockRetire.Close()
	}
	if emt.ExecModule != nil {
		emt.ExecModule.Drain()
	}
	if emt.Engine != nil {
		emt.Engine.Close()
	}
	if emt.BlockSnapshots != nil {
		emt.BlockSnapshots.Close()
	}
	if emt.ForkValidator != nil {
		emt.ForkValidator.ClearWithUnwind()
	}
	if emt.DB != nil {
		emt.DB.Close()
	}
	if emt.ExecModule != nil {
		emt.ExecModule.Close()
	}
	if emt.tb == nil && emt.Dirs.DataDir != "" {
		_ = dir.RemoveAll(emt.Dirs.DataDir)
	}
	if err != nil && emt.tb != nil {
		require.NoError(emt.tb, commonerrors.NilIfCanceled(err))
	}
}

// Stream returns stream, waiting if necessary
func (emt *ExecModuleTester) Send(req *sentryproto.InboundMessage) (errs []error) {
	emt.StreamWg.Wait()
	for _, stream := range emt.streams[req.Id] {
		if err := stream.Send(req); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (emt *ExecModuleTester) SetStatus(context.Context, *sentryproto.StatusData) (*sentryproto.SetStatusReply, error) {
	return &sentryproto.SetStatusReply{}, nil
}

func (emt *ExecModuleTester) PenalizePeer(context.Context, *sentryproto.PenalizePeerRequest) (*emptypb.Empty, error) {
	return nil, nil
}

func (emt *ExecModuleTester) SetPeerMinimumBlock(context.Context, *sentryproto.SetPeerMinimumBlockRequest) (*emptypb.Empty, error) {
	return nil, nil
}

func (emt *ExecModuleTester) SetPeerLatestBlock(context.Context, *sentryproto.SetPeerLatestBlockRequest) (*emptypb.Empty, error) {
	return nil, nil
}

func (emt *ExecModuleTester) SetPeerBlockRange(context.Context, *sentryproto.SetPeerBlockRangeRequest) (*emptypb.Empty, error) {
	return nil, nil
}

func (emt *ExecModuleTester) HandShake(ctx context.Context, in *emptypb.Empty) (*sentryproto.HandShakeReply, error) {
	return &sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH69}, nil
}

func (emt *ExecModuleTester) SendMessageByMinBlock(_ context.Context, r *sentryproto.SendMessageByMinBlockRequest) (*sentryproto.SentPeers, error) {
	emt.sentMessagesMu.Lock()
	emt.sentMessages = append(emt.sentMessages, r.Data)
	emt.sentMessagesMu.Unlock()
	return nil, nil
}

func (emt *ExecModuleTester) SendMessageById(_ context.Context, r *sentryproto.SendMessageByIdRequest) (*sentryproto.SentPeers, error) {
	emt.sentMessagesMu.Lock()
	emt.sentMessages = append(emt.sentMessages, r.Data)
	emt.sentMessagesMu.Unlock()
	return nil, nil
}

func (emt *ExecModuleTester) SendMessageToRandomPeers(_ context.Context, r *sentryproto.SendMessageToRandomPeersRequest) (*sentryproto.SentPeers, error) {
	emt.sentMessagesMu.Lock()
	emt.sentMessages = append(emt.sentMessages, r.Data)
	emt.sentMessagesMu.Unlock()
	return nil, nil
}

func (emt *ExecModuleTester) SendMessageToAll(_ context.Context, r *sentryproto.OutboundMessageData) (*sentryproto.SentPeers, error) {
	emt.sentMessagesMu.Lock()
	emt.sentMessages = append(emt.sentMessages, r)
	emt.sentMessagesMu.Unlock()
	return nil, nil
}

func (emt *ExecModuleTester) SentMessage(i int) (*sentryproto.OutboundMessageData, error) {
	emt.sentMessagesMu.Lock()
	defer emt.sentMessagesMu.Unlock()
	if i < 0 || i >= len(emt.sentMessages) {
		return nil, fmt.Errorf("no sent message for index %d found", i)
	}
	return emt.sentMessages[i], nil
}

func (emt *ExecModuleTester) Messages(req *sentryproto.MessagesRequest, stream sentryproto.Sentry_MessagesServer) error {
	if emt.streams == nil {
		emt.streams = map[sentryproto.MessageId][]sentryproto.Sentry_MessagesServer{}
	}

	for _, id := range req.Ids {
		emt.streams[id] = append(emt.streams[id], stream)
	}
	emt.StreamWg.Done()
	select {
	case <-emt.Ctx.Done():
		return nil
	case <-stream.Context().Done():
		return nil
	}
}

func (emt *ExecModuleTester) Peers(context.Context, *emptypb.Empty) (*sentryproto.PeersReply, error) {
	return &sentryproto.PeersReply{}, nil
}

func (emt *ExecModuleTester) PeerCount(context.Context, *sentryproto.PeerCountRequest) (*sentryproto.PeerCountReply, error) {
	return &sentryproto.PeerCountReply{Count: 0}, nil
}

func (emt *ExecModuleTester) PeerById(context.Context, *sentryproto.PeerByIdRequest) (*sentryproto.PeerByIdReply, error) {
	return &sentryproto.PeerByIdReply{}, nil
}

func (emt *ExecModuleTester) PeerEvents(req *sentryproto.PeerEventsRequest, server sentryproto.Sentry_PeerEventsServer) error {
	return nil
}

func (emt *ExecModuleTester) NodeInfo(context.Context, *emptypb.Empty) (*typesproto.NodeInfoReply, error) {
	return nil, nil
}

type Option func(*options)

func WithParallelStateFlushing(enabled bool) Option {
	return func(opts *options) {
		opts.parallelStateFlushing = enabled
	}
}

func WithStepSize(stepSize uint64) Option {
	return func(opts *options) {
		opts.stepSize = &stepSize
	}
}

func WithE2RetireStep(e2RetireStep uint64) Option {
	return func(opts *options) {
		opts.e2RetireStep = &e2RetireStep
	}
}

func WithGenesisSpec(gspec *types.Genesis) Option {
	return func(opts *options) {
		opts.genesis = gspec
	}
}

func WithBlockReaderWrap(wrap func(dbservices.FullBlockReader) dbservices.FullBlockReader) Option {
	return func(opts *options) {
		opts.wrapBlockReader = wrap
	}
}

func WithStateChangeConsumerWrap(wrap func(shards.StateChangeConsumer) shards.StateChangeConsumer) Option {
	return func(opts *options) {
		opts.wrapStateChangeConsumer = wrap
	}
}

// WithExecModuleDBWrap wraps the database that the exec module writes through.
func WithExecModuleDBWrap(wrap func(kv.TemporalRwDB) kv.TemporalRwDB) Option {
	return func(opts *options) {
		opts.wrapExecModuleDB = wrap
	}
}

func WithKey(key *ecdsa.PrivateKey) Option {
	return func(opts *options) {
		opts.key = key
	}
}

func WithEngine(engine rules.Engine) Option {
	return func(opts *options) {
		opts.engine = engine
	}
}

func WithPruneMode(pm prune.Mode) Option {
	return func(opts *options) {
		opts.pruneMode = &pm
	}
}

func WithTxPool() Option {
	return func(opts *options) {
		opts.withTxPool = true
	}
}

func WithEnableDomain(domain kv.Domain) Option {
	return func(opts *options) {
		opts.enableDomains = append(opts.enableDomains, domain)
	}
}

func WithChainConfig(cfg *chain.Config) Option {
	return func(opts *options) {
		opts.chainConfig = cfg
	}
}

func WithoutSystemContracts() Option {
	return func(opts *options) {
		opts.skipSystemContracts = true
	}
}

// WithAlwaysGenerateChangesets pins --experimental.always-generate-changesets
// regardless of the tester default: true for tests that reorg deeper than
// MaxReorgDepth, false for tests that rely on the windowed-changesets
// production behaviour.
func WithAlwaysGenerateChangesets(v bool) Option {
	return func(opts *options) {
		opts.alwaysGenerateChangesets = &v
	}
}

// WithMaxReorgDepth pins syncCfg.MaxReorgDepth so the changeset window
// (maxBlockNum-MaxReorgDepth) can be placed mid-batch — leaving earlier blocks
// pre-window (BAL-fold candidates) and later blocks window (per-block changeset).
func WithMaxReorgDepth(d uint64) Option {
	return func(opts *options) {
		opts.maxReorgDepth = &d
	}
}

func WithLoopBlockLimit(n uint) Option {
	return func(opts *options) {
		opts.loopBlockLimit = n
	}
}

func WithBatchSize(size datasize.ByteSize) Option {
	return func(opts *options) {
		opts.batchSize = size
	}
}

func WithSlowBlockThreshold(d time.Duration) Option {
	return func(opts *options) {
		opts.slowBlockThreshold = &d
	}
}

func WithExecWorkerCount(n int) Option {
	return func(opts *options) {
		opts.execWorkerCount = n
	}
}

func WithFcuBackgroundPrune() Option {
	return func(opts *options) {
		opts.fcuBackgroundPrune = true
	}
}

// WithAdminUnwindWired enables the admin SetHead mode-B path: the
// tester constructs a minimal storage.Provider whose BlockAligned()
// returns true and whose Unwind implements the snapshot-trim +
// writable-shadow wipe + commitment verification chain. The Provider
// is bridged into the ExecModule's Unwinder slot via an inline
// adapter (mirroring node/eth's providerUnwinderAdapter).
//
// Without this option (default), the tester leaves the Unwinder slot
// nil — mode B is unreachable and any target past
// CanUnwindToBlockNum is rejected with the legacy error.
func WithAdminUnwindWired() Option {
	return func(opts *options) {
		opts.adminUnwindWired = true
	}
}

// WithUnwindFinalizeHook runs fn when the mode-B unwind reaches
// FinalizeUnwind, so a test can assert what the node has already
// published by the time the post-commit tidying begins.
func WithUnwindFinalizeHook(fn func()) Option {
	return func(opts *options) {
		opts.unwindFinalizeHook = fn
	}
}

func WithSentryProtocol(protocol uint) Option {
	return func(opts *options) {
		opts.sentryProtocol = protocol
	}
}

// WithStateTransitionObserver exposes execution lifecycle boundaries to tests.
func WithStateTransitionObserver(observer execmodule.StateTransitionObserver) Option {
	return func(opts *options) {
		opts.stateTransitionObserver = observer
	}
}

func WithExecutionPathReporter(report func(ethconfig.BlockExecutionPath)) Option {
	return func(opts *options) {
		opts.executionPathReporter = report
	}
}

func WithExecutionFaults(faults chaos_monkey.Faults) Option {
	return func(opts *options) {
		opts.executionFaults = &faults
	}
}

// WithDefaultStateCacheBudget keeps the node's state-cache budget instead of the small test one.
func WithDefaultStateCacheBudget() Option {
	return func(opts *options) {
		opts.defaultStateCacheBudget = true
	}
}

type options struct {
	executionFaults          *chaos_monkey.Faults
	defaultStateCacheBudget  bool
	stepSize                 *uint64
	e2RetireStep             *uint64
	genesis                  *types.Genesis
	chainConfig              *chain.Config
	key                      *ecdsa.PrivateKey
	engine                   rules.Engine
	pruneMode                *prune.Mode
	withTxPool               bool
	enableDomains            []kv.Domain
	fcuBackgroundPrune       bool
	adminUnwindWired         bool
	unwindFinalizeHook       func()
	parallelStateFlushing    bool
	alwaysGenerateChangesets *bool
	maxReorgDepth            *uint64
	slowBlockThreshold       *time.Duration
	sentryProtocol           uint
	stateTransitionObserver  execmodule.StateTransitionObserver
	executionPathReporter    func(ethconfig.BlockExecutionPath)
	loopBlockLimit           uint
	batchSize                datasize.ByteSize
	execWorkerCount          int
	skipSystemContracts      bool
	wrapBlockReader          func(dbservices.FullBlockReader) dbservices.FullBlockReader
	wrapExecModuleDB         func(kv.TemporalRwDB) kv.TemporalRwDB
	wrapStateChangeConsumer  func(shards.StateChangeConsumer) shards.StateChangeConsumer
}

func applyOptions(opts []Option) options {
	defaultKey, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	defaultPruneMode := prune.MockMode
	opt := options{
		key:            defaultKey,
		pruneMode:      &defaultPruneMode,
		chainConfig:    chain.TestChainBerlinConfig,
		sentryProtocol: direct.ETH68,
	}
	for _, o := range opts {
		o(&opt)
	}
	// genesis depends on key and chainConfig
	if opt.genesis == nil {
		address := crypto.PubkeyToAddress(opt.key.PublicKey)
		opt.genesis = &types.Genesis{
			Config: opt.chainConfig,
			Alloc: types.GenesisAlloc{
				address: {Balance: big.NewInt(1 * common.Ether)},
			},
		}
	}
	if !opt.skipSystemContracts {
		addAmsterdamBuilderContracts(opt.genesis)
		if opt.genesis.Config.BogotaTime != nil {
			AddPQRegistrationContracts(opt.genesis)
		}
	}
	// engine depends on genesis
	if opt.engine == nil {
		switch {
		case opt.genesis.Config.TerminalTotalDifficultyPassed:
			opt.engine = merge.NewFaker(ethash.NewFaker())
		default:
			opt.engine = ethash.NewFaker()
		}
	}
	return opt
}

func addAmsterdamBuilderContracts(genesis *types.Genesis) {
	if genesis.Config.AmsterdamTime == nil {
		return
	}
	if genesis.Alloc == nil {
		genesis.Alloc = types.GenesisAlloc{}
	}
	genesis.Alloc[genesis.Config.GetBuilderDepositContract().Value()] = types.GenesisAccount{
		Balance: new(big.Int),
		Code:    misc.BuilderDepositRequestCode,
		Nonce:   1,
	}
	slot := common.Hash{}
	sentinel := common.HexToHash("0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
	genesis.Alloc[genesis.Config.GetBuilderExitContract().Value()] = types.GenesisAccount{
		Balance: new(big.Int),
		Code:    misc.BuilderExitRequestCode,
		Nonce:   1,
		Storage: map[common.Hash]common.Hash{slot: sentinel},
	}
}

// AddPQRegistrationContracts preserves explicit genesis entries, including accounts with no code.
func AddPQRegistrationContracts(genesis *types.Genesis) {
	if genesis.Alloc == nil {
		genesis.Alloc = types.GenesisAlloc{}
	}
	addIfMissing := func(addr common.Address, code []byte) {
		if _, ok := genesis.Alloc[addr]; ok {
			return
		}
		genesis.Alloc[addr] = types.GenesisAccount{
			Balance: new(big.Int),
			Code:    code,
			Nonce:   1,
		}
	}
	addIfMissing(genesis.Config.GetBuilderPQRegistrationContract().Value(), misc.BuilderPQRegistrationRequestCode)
	addIfMissing(genesis.Config.GetValidatorPQRegistrationContract().Value(), misc.ValidatorPQRegistrationRequestCode)
	addIfMissing(params.LeanXMSSVerifierAddress.Value(), misc.LeanXMSSVerifierCode)
}

// New creates an ExecModuleTester. When called with no options, it uses
// sensible defaults (TestChainBerlinConfig, 1 Ether alloc, ethash.NewFaker, etc.).
// Use With* options to customise.
func New(tb testing.TB, opts ...Option) *ExecModuleTester {
	opt := applyOptions(opts)

	gspec := opt.genesis
	key := opt.key
	engine := opt.engine
	pruneMode := *opt.pruneMode
	withTxPool := opt.withTxPool
	tmpdir, err := os.MkdirTemp("", "mock-sentry-*")
	if err != nil {
		panic(err)
	}
	if tb != nil {
		// we can't use tb.TempDir() here because some tests produce names long
		// enough to cause 'file name too long' errors when reused as paths
		tb.Cleanup(func() {
			_ = dir.RemoveAll(tmpdir)
		})
	}
	ctrl := gomock.NewController(tb)
	dirs := datadir.New(tmpdir)

	cfg := ethconfig.Defaults
	cfg.StateStream = true
	cfg.BatchSize = 5 * datasize.MB
	// One module per test, many at once: the production budget would let each
	// claim the whole shared envelope.
	if !opt.defaultStateCacheBudget {
		cfg.StateCacheBudget = 1 * datasize.MB
	}
	cfg.Sync.ParallelStateFlushing = opt.parallelStateFlushing
	cfg.TxPool.Disable = !withTxPool
	cfg.Dirs = dirs
	if opt.alwaysGenerateChangesets != nil {
		cfg.AlwaysGenerateChangesets = *opt.alwaysGenerateChangesets
	}
	if opt.slowBlockThreshold != nil {
		cfg.Sync.SlowBlockThreshold = opt.slowBlockThreshold
		if tb != nil {
			prevReadMetrics := dbg.KVReadLevelledMetrics
			tb.Cleanup(func() { dbg.KVReadLevelledMetrics = prevReadMetrics })
		}
	}
	if opt.maxReorgDepth != nil {
		cfg.Sync.MaxReorgDepth = *opt.maxReorgDepth
	}
	if opt.loopBlockLimit > 0 {
		cfg.Sync.LoopBlockLimit = opt.loopBlockLimit
	}
	if opt.batchSize > 0 {
		cfg.BatchSize = opt.batchSize
	}
	if opt.execWorkerCount > 0 {
		cfg.Sync.ExecWorkerCount = opt.execWorkerCount
	}
	cfg.Sync.ExecutionPathReporter = opt.executionPathReporter
	cfg.PersistReceiptsCacheV2 = true
	cfg.ChaosMonkey = false
	cfg.Snapshot.ChainName = gspec.Config.ChainName
	if opt.e2RetireStep != nil {
		cfg.Snapshot.E2RetireStep = *opt.e2RetireStep
	}
	cfg.Genesis = gspec
	cfg.Prune = pruneMode
	cfg.FcuBackgroundPrune = opt.fcuBackgroundPrune

	logLvl := log.LvlError
	if lvl, ok := os.LookupEnv("EXEC_MODULE_TESTER_LOG_LEVEL"); ok {
		logLvl, err = log.LvlFromString(lvl)
		if err != nil {
			panic(err)
		}
	}

	logger := log.Root()
	logger.SetHandler(log.LvlFilterHandler(logLvl, log.StderrHandler))

	ctx, ctxCancel := context.WithCancel(context.Background())
	if opt.executionFaults != nil {
		ctx = chaos_monkey.WithFaults(ctx, *opt.executionFaults)
	}
	var dbOpts []temporaltest.Option
	if opt.stepSize != nil {
		dbOpts = append(dbOpts, temporaltest.WithStepSize(*opt.stepSize))
	}
	db := temporaltest.NewTestDB(tb, dirs, dbOpts...)

	// Enable domains before any background goroutines start (e.g. InsertChain
	// spawns a pipeline that calls agg.OpenFolder concurrently).
	if len(opt.enableDomains) > 0 {
		agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
		for _, domain := range opt.enableDomains {
			agg.EnableDomain(domain)
		}
	}

	if _, err := snaptype.LoadSalt(dirs.Snap, true, logger); err != nil {
		panic(err)
	}

	erigonGrpcServer := remotedbserver.NewKvServer(ctx, db, nil, nil, logger)
	var stateChanges shards.StateChangeConsumer = erigonGrpcServer
	if opt.wrapStateChangeConsumer != nil {
		stateChanges = opt.wrapStateChangeConsumer(erigonGrpcServer)
	}
	allSnapshots := db.(freezeblocks.HasBlockFiles).DebugBlockFiles()
	br := freezeblocks.NewBlockReader(allSnapshots)
	var blockReader dbservices.FullBlockReader = br
	if opt.wrapBlockReader != nil {
		blockReader = opt.wrapBlockReader(br)
	}

	mock := &ExecModuleTester{
		Ctx: ctx, Cancel: ctxCancel, DB: db,
		tb:                 tb,
		Log:                logger,
		Dirs:               dirs,
		Engine:             engine,
		ChainConfig:        gspec.Config,
		Key:                key,
		Notifications:      shards.NewNotifications(stateChanges),
		stateChangesClient: direct.NewStateDiffClientDirect(erigonGrpcServer),
		PeerId:             gointerfaces.ConvertHashToH512([64]byte{0x12, 0x34, 0x50}), // "12345"
		BlockSnapshots:     allSnapshots,
		BlockReader:        blockReader,
		ReceiptsReader:     receipts.NewGenerator(dirs, br, engine, nil, 5*time.Second),
		HistoryV3:          true,
		cfg:                cfg,
	}
	mock.retirementStart, _ = mock.Notifications.Events.AddRetirementStartSubscription()
	mock.retirementDone, _ = mock.Notifications.Events.AddRetirementDoneSubscription()
	mock.stateRetirementStart, _ = mock.Notifications.Events.AddStateRetirementStartSubscription()
	mock.stateRetirementDone, _ = mock.Notifications.Events.AddStateRetirementDoneSubscription()

	if tb != nil {
		tb.Cleanup(mock.Close)
	}

	// Committed genesis will be shared between download and mock sentry
	_, mock.Genesis, err = genesiswrite.CommitGenesisBlock(mock.DB, gspec, "", datadir.New(tmpdir), mock.Log)
	var compatErr *chain.ConfigCompatError
	if err != nil && !errors.As(err, &compatErr) {
		if tb != nil {
			tb.Fatal(err)
		} else {
			panic(err)
		}
	}

	// Deploy Prague system contracts (EIP-7002, EIP-7251) when Prague is active.
	// These are required for the Merge engine's FinalizeAndAssemble to process
	// withdrawal and consolidation requests.
	if gspec.Config.IsPrague(0) && !opt.skipSystemContracts {
		if err := blockgen.InitPraguePreDeploys(mock.DB, gspec.Config, mock.Log); err != nil {
			if tb != nil {
				tb.Fatal(err)
			} else {
				panic(err)
			}
		}
	}

	blockWriter := blockio.NewBlockWriter()

	mock.Address = crypto.PubkeyToAddress(mock.Key.PublicKey)

	mock.SentryClient, err = direct.NewSentryClientDirect(opt.sentryProtocol, mock)
	require.NoError(tb, err)
	sentries := []sentryproto.SentryClient{mock.SentryClient}

	notificationReceipts := execmodule.NewReceiptsLoader(mock.ChainConfig, mock.BlockReader, receipts.NewGenerator(mock.Dirs, mock.BlockReader, mock.Engine, nil, time.Minute))
	dispatcher := execmodule.NewDispatcher(mock.ChainConfig, mock.BlockReader, mock.Notifications.Events, mock.Notifications.StateChangesConsumer, notificationReceipts, logger)
	erigonGrpcServer.SetStateChangesSnapshot(func(ctx context.Context) (*remoteproto.StateChangeBatch, error) {
		return dispatcher.StateChangesSnapshot(ctx, db)
	})

	if !cfg.TxPool.Disable {
		poolCfg := txpoolcfg.DefaultConfig
		stateChangesClient := direct.NewStateDiffClientDirect(erigonGrpcServer)
		mock.TxPool, mock.TxPoolGrpcServer, err = txpool.Assemble(
			ctx,
			poolCfg,
			mock.DB,
			kvcache.NewLatestBatchCache(),
			sentries,
			stateChangesClient,
			func() {}, /* builderNotifyNewTxns */
			logger,
			nil,
			// txpool.WithP2PFetcherWg(&mock.ReceiveWg), // this seems unecessary now status changes are async
			txpool.WithP2PSenderWg(nil),
			txpool.WithPoolDBInitializer(func(_ context.Context, _ txpoolcfg.Config, _ log.Logger) (kv.RwDB, error) {
				dbOpts := mdbx.New(dbcfg.TxPoolDB, logger)
				if tb == nil {
					return dbOpts.InMem(tmpdir).MustOpen(), nil
				}
				return mdbxtest.InMem(tb, dbOpts, tmpdir).MustOpen(), nil
			}),
		)
		if err != nil {
			tb.Fatal(err)
		}

		mock.StreamWg.Add(1)
		mock.bgComponentsEg.Go(func() error { return mock.TxPool.Run(ctx) })
		mock.StreamWg.Wait()
	}

	latestBlockBuiltStore := builder.NewLatestBlockBuiltStore()
	// ForkValidator is created after pipelineStagedSync and PipelineExecutor are ready (below).

	statusDataProvider := sentry.NewStatusDataProvider(
		db,
		mock.ChainConfig,
		mock.Genesis,
		mock.ChainConfig.ChainID.Uint64(),
		logger,
		mock.BlockReader,
	)

	mock.sentriesClient, err = sentry_multi_client.NewMultiClient(
		mock.Dirs,
		mock.DB,
		mock.ChainConfig,
		mock.Engine,
		sentries,
		mock.BlockReader,
		statusDataProvider,
		false,
		logger,
	)
	if err != nil {
		if tb != nil {
			tb.Fatal(err)
		} else {
			panic(err)
		}
	}

	snapDownloader := mockDownloader(ctrl, mock.Dirs.Snap)

	// Never closed: finishBlock sends to it concurrently to abort an in-flight seal.
	sealCancel := make(chan struct{})

	readAheader := exec.NewBlockReadAheader()
	mock.ReadAheader = readAheader
	blkBuilder := builder.NewBuilder(
		mock.DB,
		&cfg.Builder,
		mock.ChainConfig,
		mock.Engine,
		mock.BlockReader,
		stagedsync.StageExecuteBlocksCfg(
			mock.DB,
			pruneMode,
			cfg.BatchSize,
			mock.ChainConfig,
			mock.Engine,
			&vm.Config{},
			mock.Notifications,
			cfg.StateStream,
			false, /*badBlockHalt*/
			dirs,
			mock.BlockReader,
			gspec,
			cfg.Sync,
			readAheader,
		),
		nil, /*notifier*/
		&vm.Config{},
		mock.TxPool,
		sealCancel,
		latestBlockBuiltStore,
		nil, /*sdProvider*/
		logger,
	)
	mock.BlockBuilder = blkBuilder

	blockRetire := freezeblocks.NewBlockRetire(mock.Ctx, 1, dirs, mock.BlockReader, blockWriter, mock.DB, mock.ChainConfig, &cfg, mock.Notifications.Events, nil, logger)
	mock.blockRetire = blockRetire
	mock.Sync = stagedsync.New(
		cfg.Sync,
		stagedsync.DefaultStages(
			mock.Ctx,
			stagedsync.StageSnapshotsCfg(mock.DB, mock.ChainConfig, cfg.Sync, dirs, blockRetire, snapDownloader, mock.BlockReader, mock.Notifications, clparams.CaplinRetention{}, pruneMode, nil, nil),
			stagedsync.StageHeadersCfg(mock.BlockReader),
			stagedsync.StageBodiesCfg(mock.BlockReader, blockWriter),
			stagedsync.StageSendersCfg(mock.ChainConfig, false /* badBlockHalt */, dirs.Tmp, mock.BlockReader, readAheader),
			stagedsync.StageExecuteBlocksCfg(
				mock.DB,
				pruneMode,
				cfg.BatchSize,
				mock.ChainConfig,
				mock.Engine,
				&vm.Config{},
				mock.Notifications,
				cfg.StateStream,
				false, /*badBlockHalt*/
				dirs,
				mock.BlockReader,
				gspec,
				cfg.Sync,
				readAheader,
			),
			stagedsync.StageTxLookupCfg(pruneMode, dirs.Tmp, mock.BlockReader),
			stagedsync.StageFinishCfg(),
		),
		stagedsync.DefaultUnwindOrder,
		stagedsync.DefaultPruneOrder,
		logger,
		stages.ModeApplyingBlocks,
	)

	var tracer *tracers.Tracer
	if dir, ok := os.LookupEnv("MOCK_SENTRY_DEBUG_TRACER_OUTPUT_DIR"); ok {
		tracer = debugtracer.New(dir, debugtracer.WithRecordOptions(debugtracer.RecordOptions{
			DisableOnOpcodeStackRecording:  true,
			DisableOnOpcodeMemoryRecording: true,
		}))
	}

	cfg.Genesis = gspec
	execWorkers := new(atomic.Pointer[[]*exec.WorkerContext])
	pipelineStages := stageloop.NewPipelineStages(mock.Ctx, db, &cfg, mock.sentriesClient, mock.Notifications, snapDownloader, mock.BlockReader, blockRetire, tracer, nil, readAheader, execWorkers)
	mock.posStagedSync = stagedsync.New(cfg.Sync, pipelineStages, stagedsync.PipelineUnwindOrder, stagedsync.PipelinePruneOrder, logger, stages.ModeApplyingBlocks)

	// Create validation Sync and PipelineExecutor.
	validationNotifications := mock.Notifications.ForForkValidation()
	validationSync := stageloop.NewInMemoryExecution(mock.Ctx, mock.DB, &cfg, mock.sentriesClient,
		validationNotifications, mock.BlockReader, blockWriter, logger, readAheader, execWorkers)
	pipelineExecutor := execmodule.NewPipelineExecutor(mock.posStagedSync, mock.DB, mock.BlockReader, mock.ChainConfig, mock.Engine, validationSync, validationNotifications, dispatcher, logger)

	hook := stageloop.NewHook(mock.Ctx, mock.Notifications, mock.posStagedSync, mock.ChainConfig, logger, dispatcher, nil, nil, nil, mock.BlockReader)

	mock.StateCache = &execmodule.Cache{}

	accum := &execmodule.Accumulation{
		Accumulator:    mock.Notifications.Accumulator,
		RecentReceipts: mock.Notifications.RecentReceipts,
	}
	execModuleDB := mock.DB
	if opt.wrapExecModuleDB != nil {
		execModuleDB = opt.wrapExecModuleDB(mock.DB)
	}

	// AdminUnwind wiring (default disabled). When WithAdminUnwindWired()
	// is set, construct a minimal storage.Provider and an inline adapter
	// satisfying execmodule.Unwinder — kept inline so the tester doesn't
	// pull in node/eth.
	var unwinder execmodule.Unwinder
	if opt.adminUnwindWired {
		agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
		mock.adminUnwindInventory = snapshotpkg.NewInventory()
		mock.adminUnwindSnapDir = dirs.Snap
		mock.AdminUnwindProvider = storage.NewProviderForUnwindTest(storage.UnwindTestDeps{
			ChainDB:     mock.DB,
			BlockReader: br,
			Aggregator:  agg,
			ChainConfig: mock.ChainConfig,
			Inventory:   mock.adminUnwindInventory,
			SnapDir:     dirs.Snap,
			SnapTmpDir:  dirs.Tmp,
			Logger:      logger,
		})
		unwinder = testProviderUnwinder{p: mock.AdminUnwindProvider, onFinalize: opt.unwindFinalizeHook}
	}

	mock.ExecModule = execmodule.NewExecModule(
		ctx,
		mock.BlockReader,
		execModuleDB,
		pipelineExecutor,
		1, // currentBlockNumber
		mock.ChainConfig,
		blkBuilder.Build,
		blkBuilder.BuildInclusionList,
		hook,
		accum,
		mock.StateCache,
		cfg.StateCacheBudget,
		logger,
		engine,
		cfg.Sync,
		cfg.FcuBackgroundPrune,
		false, /* onlySnapDownloadOnStart */
		readAheader,
		func() error { return nil },
		unwinder,
		execmodule.WithStateTransitionObserver(opt.stateTransitionObserver),
	)
	mock.ForkValidator = mock.ExecModule.ForkValidator()

	mock.StreamWg.Add(1)
	mock.bgComponentsEg.Go(func() error {
		mock.sentriesClient.RecvMessageLoop(mock.Ctx, mock.SentryClient, &mock.ReceiveWg)
		return nil
	})
	mock.StreamWg.Wait()
	mock.StreamWg.Add(1)
	mock.bgComponentsEg.Go(func() error {
		mock.sentriesClient.RecvUploadMessageLoop(mock.Ctx, mock.SentryClient, &mock.ReceiveWg)
		return nil
	})
	mock.StreamWg.Wait()
	mock.StreamWg.Add(1)
	mock.bgComponentsEg.Go(func() error {
		mock.sentriesClient.RecvUploadHeadersMessageLoop(mock.Ctx, mock.SentryClient, &mock.ReceiveWg)
		return nil
	})
	mock.StreamWg.Wait()
	mock.StreamWg.Add(1)
	mock.bgComponentsEg.Go(func() error {
		mock.sentriesClient.RecvUploadBlockAccessListsMessageLoop(mock.Ctx, mock.SentryClient, &mock.ReceiveWg)
		return nil
	})
	mock.StreamWg.Wait()

	// app expecting that genesis will always be in db
	c := &blockgen.ChainPack{
		Headers:  []*types.Header{mock.Genesis.HeaderNoCopy()},
		Blocks:   []*types.Block{mock.Genesis},
		TopBlock: mock.Genesis,
	}
	if err = mock.InsertChain(c); err != nil {
		tb.Fatal(err)
	}
	if withTxPool {
		mock.waitForTxPoolStartup(5 * time.Second)
	}

	return mock
}

func (emt *ExecModuleTester) waitForTxPoolStartup(timeout time.Duration) {
	if err := txpoolwait.WaitForStartup(emt.Ctx, emt.TxPool, timeout); err != nil {
		if emt.tb == nil {
			emt.Close()
			panic(err)
		}
		emt.tb.Fatal(err)
	}
}

func mockDownloader(ctrl *gomock.Controller, snapRoot string) dbservices.DownloaderClient {
	snapDownloader := downloaderproto.NewMockDownloaderClient(ctrl)

	snapDownloader.EXPECT().
		Download(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&emptypb.Empty{}, nil).
		AnyTimes()

	return downloader.NewRpcClient(snapDownloader, snapRoot)
}

func (emt *ExecModuleTester) EnableLogs() {
	emt.Log.SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
}

func (emt *ExecModuleTester) Cfg() ethconfig.Config { return emt.cfg }

func (emt *ExecModuleTester) GenerateChain(n int, gen func(int, *blockgen.BlockGen)) (*blockgen.ChainPack, error) {
	return emt.GenerateChainFrom(emt.Genesis, n, gen)
}

func (emt *ExecModuleTester) GenerateChainFrom(parent *types.Block, n int, gen func(int, *blockgen.BlockGen)) (*blockgen.ChainPack, error) {
	return emt.GenerateChainWithConfig(emt.ChainConfig, parent, n, gen)
}

func (emt *ExecModuleTester) GenerateChainWithConfig(config *chain.Config, parent *types.Block, n int, gen func(int, *blockgen.BlockGen)) (*blockgen.ChainPack, error) {
	return blockgen.GenerateChain(config, parent, emt.Engine, emt.DB, n, gen)
}

func (emt *ExecModuleTester) GenerateChainWithTimeOffsets(parent *types.Block, timeOffsets []int64, gen func(int, *blockgen.BlockGen)) (*blockgen.ChainPack, error) {
	return blockgen.GenerateChainWithTimeOffsets(emt.ChainConfig, parent, emt.Engine, emt.DB, timeOffsets, gen)
}

func (emt *ExecModuleTester) InsertBlocks(ctx context.Context, blocks []*types.Block) (execmodule.ExecutionStatus, error) {
	return retryBusy(ctx, func() (execmodule.ExecutionStatus, bool, error) {
		status, err := emt.ExecModule.InsertBlocks(ctx, blocks)
		if err != nil {
			return execmodule.ExecutionStatusBusy, false, err
		}
		return status, status == execmodule.ExecutionStatusBusy, nil
	})
}

func (emt *ExecModuleTester) ValidateChain(ctx context.Context, block *types.Block) (execmodule.ValidationResult, error) {
	return retryBusy(ctx, func() (execmodule.ValidationResult, bool, error) {
		result, err := emt.ExecModule.ValidateChain(ctx, block)
		if err != nil {
			return execmodule.ValidationResult{}, false, err
		}
		return result, result.ValidationStatus == execmodule.ExecutionStatusBusy, nil
	})
}

func (emt *ExecModuleTester) UpdateForkChoice(ctx context.Context, header *types.Header, opts ...UFCOpt) (execmodule.ForkChoiceResult, error) {
	ufcOpts := applyUfcOpts(opts...)
	return retryBusy(ctx, func() (execmodule.ForkChoiceResult, bool, error) {
		result, err := emt.ExecModule.UpdateForkChoice(ctx, header.Hash(), ufcOpts.safeHash, ufcOpts.finalisedHash)
		if err != nil {
			return execmodule.ForkChoiceResult{}, false, err
		}
		return result, result.Status == execmodule.ExecutionStatusBusy, nil
	})
}

func (emt *ExecModuleTester) WaitForBlockRetirement(ctx context.Context) error {
	select {
	case started := <-emt.retirementStart:
		if !started {
			return nil
		}
	case <-ctx.Done():
		return fmt.Errorf("waiting for block retirement start: %w", ctx.Err())
	}

	select {
	case <-emt.retirementDone:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for block retirement completion: %w", ctx.Err())
	}
}

func (emt *ExecModuleTester) WaitForStateRetirement(ctx context.Context) error {
	select {
	case started := <-emt.stateRetirementStart:
		if !started {
			return nil
		}
	case <-ctx.Done():
		return fmt.Errorf("waiting for state retirement start: %w", ctx.Err())
	}

	select {
	case <-emt.stateRetirementDone:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for state retirement completion: %w", ctx.Err())
	}
}

func (emt *ExecModuleTester) InsertValidateAndUfc1By1(ctx context.Context, blocks []*types.Block, opt ...IVUOpt) error {
	ivuOpts := applyIVUOpts(opt...)
	if len(ivuOpts.fcuOptSeq) > 0 && len(ivuOpts.fcuOptSeq) != len(blocks) {
		panic(fmt.Errorf("length of fcuOptSeq %d must equal length of blocks %d", len(ivuOpts.fcuOptSeq), len(blocks)))
	}
	insertStatus, err := emt.InsertBlocks(ctx, blocks)
	if err != nil {
		return err
	}
	if insertStatus != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf("unexpected insertBlocks status: %s", insertStatus)
	}
	for i, block := range blocks {
		header := block.Header()
		validationResult, err := emt.ValidateChain(ctx, block)
		if err != nil {
			return err
		}
		if validationResult.ValidationStatus != execmodule.ExecutionStatusSuccess {
			return fmt.Errorf("unexpected validateChain status: %s (block %d, validation error: %q)",
				validationResult.ValidationStatus, header.Number.Uint64(), validationResult.ValidationError)
		}
		var ufcOpt []UFCOpt
		if len(ivuOpts.fcuOptSeq) > 0 {
			ufcOpt = ivuOpts.fcuOptSeq[i]
		}
		forkChoiceResult, err := emt.UpdateForkChoice(ctx, header, ufcOpt...)
		if err != nil {
			return err
		}
		if forkChoiceResult.Status != execmodule.ExecutionStatusSuccess {
			return fmt.Errorf("unexpected updateForkChoice status: %s", forkChoiceResult.Status)
		}
		if ivuOpts.waitForBlockRetirement {
			err := emt.WaitForBlockRetirement(ctx)
			if err != nil {
				return err
			}
		}
		if ivuOpts.waitForStateFiles {
			err := emt.WaitForStateRetirement(ctx)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (emt *ExecModuleTester) AssembleBlock(ctx context.Context, params *builder.Parameters) (uint64, error) {
	if err := emt.WaitForTxPool(ctx, params.ParentHash); err != nil {
		return 0, err
	}
	return retryBusy(ctx, func() (uint64, bool, error) {
		result, err := emt.ExecModule.AssembleBlock(ctx, params)
		if err != nil {
			return 0, false, err
		}
		return result.PayloadID, result.Busy, nil
	})
}

func (emt *ExecModuleTester) WaitForTxPool(ctx context.Context, parentHash common.Hash) error {
	return txpoolwait.WaitForParent(ctx, emt.DB, emt.BlockReader, emt.TxPool, parentHash)
}

func (emt *ExecModuleTester) GetAssembledBlock(ctx context.Context, payloadID uint64) (*types.Block, error) {
	return retryBusy(ctx, func() (*types.Block, bool, error) {
		result, err := emt.ExecModule.GetAssembledBlock(ctx, payloadID)
		if err != nil {
			return nil, false, err
		}
		if result.Unknown {
			return nil, false, chainreader.ErrUnknownPayload
		}
		if result.Block == nil {
			return nil, result.Busy, nil
		}
		return result.Block.Block, result.Busy, nil
	})
}

func retryBusy[T any](ctx context.Context, f func() (T, bool, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var retryBackoff backoff.BackOff
	retryBackoff = backoff.NewConstantBackOff(time.Millisecond)
	retryBackoff = backoff.WithContext(retryBackoff, ctx)
	return backoff.RetryWithData(
		func() (T, error) {
			result, busy, err := f()
			if err != nil {
				return generics.Zero[T](), backoff.Permanent(err)
			}
			if busy {
				return generics.Zero[T](), errors.New("retrying busy")
			}
			return result, nil
		},
		retryBackoff,
	)
}

func (emt *ExecModuleTester) insertChain(chain *blockgen.ChainPack) error {
	wr := chainreader.NewChainReaderEth1(emt.ChainConfig, emt.ExecModule, time.Hour)

	streamCtx, cancel := context.WithCancel(emt.Ctx)
	defer cancel()
	stream, err := emt.stateChangesClient.StateChanges(streamCtx, &remoteproto.StateChangeRequest{WithStorage: false, WithTransactions: false}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}

	insertedBlocks := map[uint64]struct{}{}

	for i := 0; i < chain.Length(); i++ {
		if err := chain.Blocks[i].HashCheck(false); err != nil {
			return err
		}
		insertedBlocks[chain.Blocks[i].NumberU64()] = struct{}{}
	}

	if err := wr.InsertBlocks(emt.Ctx, chain.Blocks); err != nil {
		return err
	}

	tipHash := chain.TopBlock.Hash()

	status, verr, _, err := wr.UpdateForkChoice(emt.Ctx, tipHash, emt.Genesis.Hash(), emt.Genesis.Hash())
	if err != nil {
		return err
	}

	if status != execmodule.ExecutionStatusSuccess {
		if verr != nil {
			return fmt.Errorf("insertion failed for block %d, code: %s err: %s", chain.Blocks[chain.Length()-1].NumberU64(), status.String(), *verr)
		}
		return fmt.Errorf("insertion failed for block %d, code: %s", chain.Blocks[chain.Length()-1].NumberU64(), status.String())
	}

	// UpdateForkChoice calls commit asyncronously so we need to
	// wait for confimation that the headers are processed before
	// returning to the caller
	lastSeenBlock := chain.Headers[0].Number.Uint64()

	for len(insertedBlocks) > 0 {
		req, err := stream.Recv()
		if err != nil {
			if emt.Ctx.Err() != nil {
				break
			}
			if streamCtx.Err() != nil {
				return fmt.Errorf("block insert recv timed out: %d remaining", len(insertedBlocks))
			}
			return fmt.Errorf("block insert recv failed: %w, %d remaining", err, len(insertedBlocks))
		}

		for _, change := range req.ChangeBatch {
			if change.Direction == remoteproto.Direction_UNWIND {
				continue
			}
			for lastSeenBlock <= change.BlockHeight {
				delete(insertedBlocks, lastSeenBlock)
				lastSeenBlock++
			}
		}
	}

	// Notification delivery can precede FCU cleanup of shared execution state.
	emt.ExecModule.Drain()

	roTx, err := emt.DB.BeginRo(emt.Ctx)
	if err != nil {
		return err
	}
	defer roTx.Rollback()
	// Check if the latest header was imported or rolled back
	if rawdb.ReadHeader(roTx, chain.TopBlock.Hash(), chain.TopBlock.NumberU64()) == nil {
		return fmt.Errorf("did not import block %d %x", chain.TopBlock.NumberU64(), chain.TopBlock.Hash())
	}
	execAt, err := stages.GetStageProgress(roTx, stages.Execution)
	if err != nil {
		return err
	}
	if execAt < chain.TopBlock.NumberU64() {
		return fmt.Errorf("sentryMock.InsertChain end up with Execution stage progress: %d < %d", execAt, chain.TopBlock.NumberU64())
	}
	if rawdb.ReadHeadBlockHash(roTx) != chain.TopBlock.Hash() {
		return fmt.Errorf("did not import block %d %x", chain.TopBlock.NumberU64(), chain.TopBlock.Hash())
	}
	return nil
}

func (emt *ExecModuleTester) insertChainPoW(chain *blockgen.ChainPack) error {
	tip := chain.TopBlock
	currentHeader, err := emt.ExecModule.CurrentHeader(emt.Ctx)
	if err != nil {
		return err
	}
	currentHash := currentHeader.Hash()
	currentNumber := currentHeader.Number.Uint64()
	currentTd, err := emt.ExecModule.GetTD(emt.Ctx, &currentHash, &currentNumber)
	if err != nil {
		return err
	}
	if currentTd == nil {
		return fmt.Errorf("total difficulty not found for current head %d %x", currentNumber, currentHash)
	}
	firstBlock := chain.Blocks[0]
	firstNumber := firstBlock.NumberU64()
	if firstNumber == 0 {
		return emt.insertChain(chain)
	}
	parentHash := firstBlock.ParentHash()
	parentNumber := firstNumber - 1
	parentTd, err := emt.ExecModule.GetTD(emt.Ctx, &parentHash, &parentNumber)
	if err != nil {
		return err
	}
	if parentTd == nil {
		return fmt.Errorf("total difficulty not found for parent %d %x", parentNumber, parentHash)
	}
	candidateTd := new(uint256.Int).Set(parentTd)
	for _, block := range chain.Blocks {
		difficulty := block.Difficulty()
		if _, overflow := candidateTd.AddOverflow(candidateTd, &difficulty); overflow {
			return fmt.Errorf("total difficulty overflows for block %d %x", block.NumberU64(), block.Hash())
		}
	}
	if !ethash.ShouldReorg(currentTd, currentNumber, currentHash, candidateTd, tip.NumberU64(), tip.Hash()) {
		wr := chainreader.NewChainReaderEth1(emt.ChainConfig, emt.ExecModule, time.Hour)
		for _, block := range chain.Blocks {
			if err := block.HashCheck(false); err != nil {
				return err
			}
		}
		return wr.InsertBlocks(emt.Ctx, chain.Blocks)
	}
	return emt.insertChain(chain)
}

func (emt *ExecModuleTester) InsertChain(chain *blockgen.ChainPack) error {
	if chain.Length() == 0 {
		return nil
	}
	tipDifficulty := chain.TopBlock.Difficulty()
	if !tipDifficulty.IsZero() {
		return emt.insertChainPoW(chain)
	}
	return emt.insertChain(chain)
}

func (emt *ExecModuleTester) NewHistoryStateReader(blockNum uint64, tx kv.TemporalTx) state.StateReader {
	r, err := rpchelper.CreateHistoryStateReader(context.Background(), tx, blockNum, 0, emt.BlockReader.TxnumReader())
	if err != nil {
		panic(err)
	}
	return r
}

func (emt *ExecModuleTester) NewStateReader(tx kv.TemporalTx) state.StateReader {
	return state.NewReaderV3(execctx.NewTemporalTxStateGetter(tx))
}

func (emt *ExecModuleTester) BlocksIO() (dbservices.FullBlockReader, *blockio.BlockWriter) {
	return emt.BlockReader, blockio.NewBlockWriter()
}

func (emt *ExecModuleTester) Current(tx kv.Tx) *types.Block {
	if tx != nil {
		b, err := emt.BlockReader.CurrentBlock(tx)
		if err != nil {
			panic(err)
		}
		return b
	}
	tx, err := emt.DB.BeginRo(context.Background())
	if err != nil {
		panic(err)
	}
	defer tx.Rollback()
	b, err := emt.BlockReader.CurrentBlock(tx)
	if err != nil {
		panic(err)
	}
	return b
}

// TruncateChangeSetsBelow deletes ChangeSets3 entries whose block-number
// prefix is < blockNum. Used by admin SetHead mode-B tests to lift
// rawtemporaldb.CanUnwindToBlockNum past a chosen target so the dispatch
// in execmodule.SetHead routes to setHeadModeB instead of the legacy
// "minimum unwindable block" rejection.
//
// CanUnwindToBlockNum derives the floor from the lowest blockNum in
// ChangeSets3 (via changeset.ReadLowestUnwindableBlock, with minor
// off-by-one adjustment). Truncating below N makes the floor N-1; a
// SetHead target < N-1 then routes through mode B.
//
// Test helper only. Production diffset retention is managed by the
// execution-component prune lifecycle.
// RescanAdminUnwindInventory rescans the snap dir and adds every
// state-domain and block snapshot primary file to the Inventory the
// admin-unwind Provider observes. Required between block execution
// (which produces files) and SetHead (which iterates the Inventory
// for snapshot-trim) — without it, mode B's snapshot-trim sub-op
// remains a no-op even when over-step files exist on disk.
//
// No-op when WithAdminUnwindWired() was not set. Safe to call
// multiple times: AddFile is idempotent for already-tracked names.
func (emt *ExecModuleTester) RescanAdminUnwindInventory(tb testing.TB) {
	tb.Helper()
	if emt.adminUnwindInventory == nil {
		return
	}
	// Quiesce the aggregator before snapshotting the on-disk layout into the
	// inventory. Background build+merge that runs after this scan would delete
	// boundary-step files (e.g. merging v2.0-storage.1-2.kv into a wider file),
	// leaving the inventory pointing at files the mode-B regen path can no
	// longer open. Admin SetHead is a deliberate stop-the-world op, so waiting
	// for the aggregator to settle here mirrors production.
	if agg, ok := emt.DB.(dbstate.HasAgg); ok {
		if a, ok := agg.Agg().(*dbstate.Aggregator); ok {
			<-a.WaitForBuildAndMerge(emt.Ctx)
		}
	}
	freshly := storage.BuildInventoryFromSnapDirForTest(emt.adminUnwindSnapDir)
	for _, f := range freshly.AllLocalFiles() {
		_ = emt.adminUnwindInventory.AddFile(f)
	}
}

func (emt *ExecModuleTester) TruncateChangeSetsBelow(tb testing.TB, blockNum uint64) {
	tb.Helper()
	rwTx, err := emt.DB.BeginRw(emt.Ctx)
	require.NoError(tb, err)
	defer rwTx.Rollback()

	c, err := rwTx.RwCursor(kv.ChangeSets3)
	require.NoError(tb, err)
	defer c.Close()

	upper := dbutils.EncodeBlockNumber(blockNum)
	for k, _, err := c.First(); k != nil && bytes.Compare(k, upper) < 0; k, _, err = c.Next() {
		require.NoError(tb, err)
		require.NoError(tb, c.DeleteCurrent())
	}
	require.NoError(tb, rwTx.Commit())
}

// testProviderUnwinder bridges execmodule.Unwinder to *storage.Provider
// inside the tester. Mirrors node/eth's providerUnwinderAdapter
// field-for-field; duplicated here to avoid importing node/eth (which
// would be heavyweight and wrong-direction layering for a test helper).
type testProviderUnwinder struct {
	p          *storage.Provider
	onFinalize func()
}

func (a testProviderUnwinder) BlockAligned() bool { return a.p.BlockAligned() }

func (a testProviderUnwinder) Unwind(ctx context.Context, toBlock uint64, args execmodule.UnwindArgs) error {
	return a.p.Unwind(ctx, toBlock, storage.UnwindOpts{Tx: args.Tx, Engine: args.Engine})
}

func (a testProviderUnwinder) FinalizeUnwind() error {
	if a.onFinalize != nil {
		a.onFinalize()
	}
	return a.p.FinalizeUnwind()
}

func (a testProviderUnwinder) AbortUnwind() { a.p.AbortUnwind() }

func (a testProviderUnwinder) SetUnwindInProgress(v bool) { a.p.SetUnwindInProgress(v) }

func (a testProviderUnwinder) WaitForBuildAndMergeQuiescence(timeout time.Duration) error {
	return a.p.WaitForBuildAndMergeQuiescence(timeout)
}

func NewWithExecLag(tb testing.TB, lag, ahead int, opts ...Option) (*ExecModuleTester, *blockgen.ChainPack) {
	tb.Helper()
	ctx := tb.Context()
	key, err := crypto.GenerateKey()
	require.NoError(tb, err)
	addr := crypto.PubkeyToAddress(key.PublicKey)
	genesis := &types.Genesis{Config: chain.AllProtocolChanges, Alloc: types.GenesisAlloc{addr: {Balance: big.NewInt(1e18)}}}
	m := New(tb, append([]Option{WithGenesisSpec(genesis), WithKey(key)}, opts...)...)
	chainPack, err := m.GenerateChain(1+lag+ahead, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(uint64(i), addr, uint256.NewInt(1), 50000, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil), *types.LatestSignerForChainID(nil), key)
		require.NoError(tb, err)
		b.AddTx(txn)
	})
	require.NoError(tb, err)
	require.NoError(tb, m.InsertValidateAndUfc1By1(ctx, chainPack.Blocks[:1]))

	InsertUnexecutedCanonical(tb, m, chainPack.Blocks[1:1+lag])
	return m, chainPack
}

// InsertUnexecutedCanonical inserts blocks and marks them canonical without executing them.
func InsertUnexecutedCanonical(tb testing.TB, m *ExecModuleTester, blocks []*types.Block) {
	tb.Helper()
	ctx := tb.Context()
	_, err := m.InsertBlocks(ctx, blocks)
	require.NoError(tb, err)
	head := blocks[len(blocks)-1].NumberU64()
	require.NoError(tb, m.DB.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		maxTxNum, err := rawdbv3.TxNums.Max(ctx, tx, blocks[0].NumberU64()-1)
		if err != nil {
			return err
		}
		for _, b := range blocks {
			maxTxNum += uint64(len(b.Transactions())) + 2
			if err := rawdbv3.TxNums.Append(tx, b.NumberU64(), maxTxNum); err != nil {
				return err
			}
			if err := rawdb.WriteCanonicalHash(tx, b.Hash(), b.NumberU64()); err != nil {
				return err
			}
		}
		for _, stage := range []stages.SyncStage{stages.Headers, stages.Bodies, stages.Senders} {
			if err := stages.SaveStageProgress(tx, stage, head); err != nil {
				return err
			}
		}
		return nil
	}))
}
