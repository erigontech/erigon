package stages

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock_services "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type orderedPayloadValidator struct {
	slow  common.Hash
	calls []common.Hash
}

func (v *orderedPayloadValidator) NewPayloadWithAdmission(ctx context.Context, payload *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
	v.calls = append(v.calls, payload.BlockHash)
	if payload.BlockHash == v.slow {
		<-ctx.Done()
		return admitted(ctx)(execution_client.PayloadStatusNone, ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return admitted(ctx)(execution_client.PayloadStatusNone, err)
	}
	return execution_client.PayloadStatusNotValidated, nil
}

type storedParentPayloadTestStore struct {
	has          bool
	status       execution_client.PayloadStatus
	statusFound  bool
	block        *cltypes.SignedBeaconBlock
	markRetained bool
	marked       execution_client.PayloadStatus
	markedGas    uint64
	requeued     []forkchoice.PendingELPayload
}

type chainTipBatchForkGraph struct {
	fork_graph.ForkGraph
	parents     map[common.Hash]*cltypes.SignedBeaconBlock
	parentState *state2.CachingBeaconState
	envelopesMu sync.RWMutex
	envelopes   map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	rejected    map[common.Hash]bool
	added       map[common.Hash]int
	insertOnAdd bool
	envReads    map[common.Hash]int
	anchorSlot  *uint64
	dumpErr     error
	current     common.Hash
	envReadErr  error
	addErr      map[common.Hash]error
	onState     func()
	replayMu    sync.Mutex
	replayErr   error
	replayTotal int
	replayErrAt int
	replayNil   bool
	replayCalls map[common.Hash]int
}

func (g *chainTipBatchForkGraph) failReplayCall(n int, err error) {
	g.replayMu.Lock()
	defer g.replayMu.Unlock()
	g.replayErr, g.replayErrAt = err, n
}

func (g *chainTipBatchForkGraph) replayCount(root common.Hash) int {
	g.replayMu.Lock()
	defer g.replayMu.Unlock()
	return g.replayCalls[root]
}

type chainTipBatchEnvelopeSentinel struct {
	sentinelproto.SentinelClient
	response   []byte
	responses  [][]byte
	calls      int
	onRequest  func(context.Context) error
	banMu      sync.Mutex
	banned     []string
	banCtxErrs []error
	plainBans  []string
	deadlines  []time.Duration
	requests   []chainTipBatchEnvelopeRequest
	lastData   []byte
}

func (s *chainTipBatchEnvelopeSentinel) banCalls() []string {
	s.banMu.Lock()
	defer s.banMu.Unlock()
	return slices.Clone(s.banned)
}

func (s *chainTipBatchEnvelopeSentinel) requireBans(t *testing.T, wantInvalidData ...string) {
	t.Helper()
	s.banMu.Lock()
	invalidData, plain := slices.Compact(slices.Clone(s.banned)), slices.Clone(s.plainBans)
	s.banMu.Unlock()
	if len(wantInvalidData) == 0 {
		require.Empty(t, invalidData, "invalid-data bans")
	} else {
		require.Equal(t, wantInvalidData, invalidData, "invalid-data bans")
	}
	require.Empty(t, plain, "plain bans")
}

func (s *chainTipBatchEnvelopeSentinel) requireNoBans(t *testing.T) {
	t.Helper()
	s.requireBans(t)
}

type chainTipBatchEnvelopeRequest struct {
	roots int
	at    time.Time
}

func (s *chainTipBatchEnvelopeSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls++
	s.lastData = req.Data
	size, _ := binary.Uvarint(req.Data)
	s.requests = append(s.requests, chainTipBatchEnvelopeRequest{roots: int(size) / 32, at: time.Now()})
	if deadline, ok := ctx.Deadline(); ok {
		s.deadlines = append(s.deadlines, time.Until(deadline))
	}
	if s.onRequest != nil {
		if err := s.onRequest(ctx); err != nil {
			return nil, err
		}
	}
	response := s.response
	if len(s.responses) > 0 {
		response = s.responses[min(s.calls, len(s.responses))-1]
	}
	return &sentinelproto.ResponseData{Data: response, Peer: &sentinelproto.Peer{Pid: "envelope-peer"}}, nil
}

func (*chainTipBatchEnvelopeSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func (s *chainTipBatchEnvelopeSentinel) BanPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.banMu.Lock()
	defer s.banMu.Unlock()
	s.plainBans = append(s.plainBans, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *chainTipBatchEnvelopeSentinel) BanPeerForInvalidData(ctx context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.banMu.Lock()
	defer s.banMu.Unlock()
	s.banned = append(s.banned, peer.Pid)
	s.banCtxErrs = append(s.banCtxErrs, ctx.Err())
	return &sentinelproto.EmptyMessage{}, nil
}

func (g *chainTipBatchForkGraph) AddChainSegment(block *cltypes.SignedBeaconBlock, _ bool) (*state2.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	root, err := block.Block.HashSSZ()
	if err != nil {
		return nil, fork_graph.InvalidBlock, err
	}
	g.added[common.Hash(root)]++
	if err := g.addErr[common.Hash(root)]; err != nil {
		return nil, fork_graph.InvalidBlock, err
	}
	if g.insertOnAdd {
		g.parents[common.Hash(root)] = block
		return g.parentState, fork_graph.Success, nil
	}
	return nil, fork_graph.PreValidated, nil
}

func (g *chainTipBatchForkGraph) CurrentStateLocked(root common.Hash) *state2.CachingBeaconState {
	if g.onState != nil {
		g.onState()
	}
	if g.current != (common.Hash{}) && root == g.current {
		return g.parentState
	}
	return g.ForkGraph.CurrentStateLocked(root)
}

func (g *chainTipBatchForkGraph) AnchorSlot() uint64 {
	if g.anchorSlot != nil {
		return *g.anchorSlot
	}
	return g.ForkGraph.AnchorSlot()
}

func (g *chainTipBatchForkGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if parent, ok := g.parents[root]; ok {
		return parent.SignedBeaconBlockHeader().Header, true
	}
	return g.ForkGraph.GetHeader(root)
}

func (g *chainTipBatchForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if parent, ok := g.parents[root]; ok {
		return parent, true
	}
	return g.ForkGraph.GetBlock(root)
}

func (g *chainTipBatchForkGraph) ReplayState(root common.Hash) (*state2.CachingBeaconState, error) {
	g.replayMu.Lock()
	if g.replayCalls == nil {
		g.replayCalls = map[common.Hash]int{}
	}
	g.replayCalls[root]++
	g.replayTotal++
	replayErr, replayNil := g.replayErr, g.replayNil
	if g.replayErrAt != 0 && g.replayTotal != g.replayErrAt {
		replayErr = nil
	}
	g.replayMu.Unlock()
	if replayErr != nil {
		return nil, replayErr
	}
	if replayNil {
		return nil, nil
	}
	if _, ok := g.parents[root]; ok {
		return g.parentState.Copy()
	}
	return g.ForkGraph.ReplayState(root)
}

func (g *chainTipBatchForkGraph) GetCurrentJustifiedCheckpoint(root common.Hash) (solid.Checkpoint, bool) {
	if _, ok := g.parents[root]; ok {
		return g.parentState.CurrentJustifiedCheckpoint(), true
	}
	return g.ForkGraph.GetCurrentJustifiedCheckpoint(root)
}

func (g *chainTipBatchForkGraph) HasEnvelope(root common.Hash) bool {
	if g.IsEnvelopeRejected(root) {
		return false
	}
	g.envelopesMu.RLock()
	defer g.envelopesMu.RUnlock()
	_, ok := g.envelopes[root]
	return ok || g.ForkGraph.HasEnvelope(root)
}

func (g *chainTipBatchForkGraph) RejectEnvelope(root common.Hash) bool {
	if !g.IsBlockRetained(root) {
		return false
	}
	g.envelopesMu.Lock()
	defer g.envelopesMu.Unlock()
	if g.rejected == nil {
		g.rejected = make(map[common.Hash]bool)
	}
	g.rejected[root] = true
	g.ClearPayloadAccepted(root)
	g.MarkPayloadUnavailable(root)
	return true
}

func (g *chainTipBatchForkGraph) IsEnvelopeRejected(root common.Hash) bool {
	g.envelopesMu.RLock()
	defer g.envelopesMu.RUnlock()
	return g.rejected[root] || g.ForkGraph.IsEnvelopeRejected(root)
}

func (g *chainTipBatchForkGraph) ReadEnvelopeFromDisk(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	g.envelopesMu.Lock()
	defer g.envelopesMu.Unlock()
	if g.envReads == nil {
		g.envReads = map[common.Hash]int{}
	}
	g.envReads[root]++
	if g.envReadErr != nil {
		return nil, g.envReadErr
	}
	if envelope, ok := g.envelopes[root]; ok {
		return envelope, nil
	}
	return g.ForkGraph.ReadEnvelopeFromDisk(root)
}

func (g *chainTipBatchForkGraph) DumpEnvelopeOnDisk(root common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) error {
	g.envelopesMu.Lock()
	defer g.envelopesMu.Unlock()
	if g.dumpErr != nil {
		return g.dumpErr
	}
	g.envelopes[root] = envelope
	return nil
}

func (g *chainTipBatchForkGraph) IsBlockRetained(root common.Hash) bool {
	if _, ok := g.parents[root]; ok {
		return true
	}
	guard, ok := g.ForkGraph.(interface{ IsBlockRetained(common.Hash) bool })
	return ok && guard.IsBlockRetained(root)
}

func (g *chainTipBatchForkGraph) WithRetainedBlock(root common.Hash, fn func(func(common.Hash) bool)) bool {
	if !g.IsBlockRetained(root) {
		return false
	}
	fn(g.IsBlockRetained)
	return true
}

func (s *storedParentPayloadTestStore) HasEnvelope(common.Hash) bool { return s.has }

func (s *storedParentPayloadTestStore) GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool) {
	return s.status, s.statusFound
}

func (s *storedParentPayloadTestStore) GetBlock(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return s.block, s.block != nil
}

func (s *storedParentPayloadTestStore) RecordGloasPayloadResult(root common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus, _ error) (execution_client.PayloadStatus, bool) {
	return s.RestoreGloasPayloadStatus(root, payload, status)
}

func (s *storedParentPayloadTestStore) RestoreGloasPayloadStatus(_ common.Hash, payload *cltypes.Eth1Block, status execution_client.PayloadStatus) (execution_client.PayloadStatus, bool) {
	s.marked = status
	s.markedGas = payload.GasLimit
	return status, s.markRetained
}

func (s *storedParentPayloadTestStore) RequeuePendingELPayload(payload forkchoice.PendingELPayload) {
	s.requeued = append(s.requeued, payload)
}

func newChainTipBatchFixture(t *testing.T, replayStatus execution_client.PayloadStatus) (*Cfg, *chainTipBatchForkGraph, common.Hash, *cltypes.SignedBeaconBlock, *cltypes.SignedBeaconBlock, *testExecutionEngine) {
	return newChainTipBatchFixtureWithRecordedStatus(t, replayStatus, true)
}

func newChainTipBatchFixtureWithRecordedStatus(t *testing.T, replayStatus execution_client.PayloadStatus, recordStatus bool) (*Cfg, *chainTipBatchForkGraph, common.Hash, *cltypes.SignedBeaconBlock, *cltypes.SignedBeaconBlock, *testExecutionEngine) {
	return newChainTipBatchFixtureWithBlob(t, replayStatus, recordStatus, false)
}

func newChainTipBatchFixtureWithBlob(t *testing.T, replayStatus execution_client.PayloadStatus, recordStatus, withBlob bool) (*Cfg, *chainTipBatchForkGraph, common.Hash, *cltypes.SignedBeaconBlock, *cltypes.SignedBeaconBlock, *testExecutionEngine) {
	t.Helper()

	beaconCfg, anchorState, parentBid, envelope, _ := validAnchorEnvelopeFixture(t, 0)
	beaconCfg.AltairForkEpoch = 0
	beaconCfg.BellatrixForkEpoch = 0
	beaconCfg.CapellaForkEpoch = 0
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.ElectraForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	beaconCfg.InitializeForkSchedule()
	require.NoError(t, anchorState.SetSlot(63))
	anchorBid := anchorState.GetLatestExecutionPayloadBid().Copy()
	anchorBid.ParentBlockHash = parentBid.ParentBlockHash
	anchorState.SetLatestExecutionPayloadBid(anchorBid)
	anchorState.SetLatestBlockHash(parentBid.ParentBlockHash)
	anchorRoot, err := anchorState.BlockRoot()
	require.NoError(t, err)

	parentState, err := anchorState.Copy()
	require.NoError(t, err)
	require.NoError(t, parentState.SetSlot(envelope.Message.Payload.SlotNumber))
	if !recordStatus {
		parentState.SetCurrentEpochParticipation(solid.NewParticipationBitList(parentState.ValidatorLength(), int(beaconCfg.ValidatorRegistryLimit)))
		parentState.SetPreviousEpochParticipation(solid.NewParticipationBitList(parentState.ValidatorLength(), int(beaconCfg.ValidatorRegistryLimit)))
		anchorCheckpoint := solid.Checkpoint{Epoch: anchorState.Slot() / beaconCfg.SlotsPerEpoch, Root: anchorRoot}
		parentState.SetPreviousJustifiedCheckpoint(anchorCheckpoint)
		parentState.SetCurrentJustifiedCheckpoint(anchorCheckpoint)
		parentState.SetFinalizedCheckpoint(anchorCheckpoint)
	}
	parentBid.ParentBlockRoot = anchorRoot
	if withBlob {
		commitment := new(cltypes.KZGCommitment)
		versionedHash, err := utils.KzgCommitmentToVersionedHash(common.Bytes48(*commitment))
		require.NoError(t, err)
		txn := &types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{GasLimit: 21_000, To: &common.Address{1}}},
			BlobVersionedHashes:   []common.Hash{versionedHash},
		}
		raw, err := types.MarshalTransactionsBinary(types.Transactions{txn})
		require.NoError(t, err)
		envelope.Message.Payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(raw)
		envelope.Message.Payload.BlobGasUsed = misc.GetBlobGasUsed(1)
		parentBid.BlobKzgCommitments.EnsureStaticProgressive(cltypes.MaxBlobsCommittmentsPerBlock, 48)
		parentBid.BlobKzgCommitments.Append(commitment)
	}
	envelope.Message.ParentBeaconBlockRoot = anchorRoot
	envelope.Message.Payload.Time = state2.ComputeTimestampAtSlot(parentState, parentState.Slot())
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(beaconCfg, envelope.Message.ExecutionRequests))
	envelope.Message.Payload.BlockHash, err = envelope.Message.Payload.ComputeBlockHash(&envelope.Message.ParentBeaconBlockRoot, requestsHash, nil)
	require.NoError(t, err)
	parentBid.BlockHash = envelope.Message.Payload.BlockHash
	parentState.SetLatestExecutionPayloadBid(parentBid)
	parentState.SetLatestBlockHash(envelope.Message.Payload.ParentHash)
	parentState.SetPayloadExpectedWithdrawals(envelope.Message.Payload.Withdrawals)
	parent := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.GloasVersion)
	parent.Block.Slot = envelope.Message.Payload.SlotNumber
	parent.Block.ParentRoot = anchorRoot
	parent.Block.Body.GetSignedExecutionPayloadBid().Message = parentBid
	parentState.SetLatestBlockHeader(parent.SignedBeaconBlockHeader().Header)
	parent.Block.StateRoot, err = parentState.HashSSZ()
	require.NoError(t, err)
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	stateBlockRoot, err := parentState.BlockRoot()
	require.NoError(t, err)
	require.Equal(t, parentRoot, stateBlockRoot)
	envelope.Message.BeaconBlockRoot = parentRoot
	privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	signAnchorEnvelope(t, parentState, privKey, envelope, parent.Block.Slot)

	baseGraph, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	graph := &chainTipBatchForkGraph{
		ForkGraph: baseGraph,
		parents: map[common.Hash]*cltypes.SignedBeaconBlock{
			parentRoot: parent,
		},
		parentState: parentState,
		envelopes: map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{
			parentRoot: envelope,
		},
		added: make(map[common.Hash]int),
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconCfg)
	engine := &testExecutionEngine{payloadStatus: replayStatus}
	emitter := beaconevents.NewEventEmitter()
	store, err := forkchoice.NewForkChoiceStore(
		clock,
		anchorState,
		engine,
		pool.NewOperationsPool(beaconCfg),
		graph,
		emitter,
		synced_data.NewSyncedDataManager(beaconCfg, true),
		nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(),
		false,
		nil,
	)
	require.NoError(t, err)
	store.OnTick((parent.Block.Slot + 1) * beaconCfg.SecondsPerSlot * 1000)
	if recordStatus {
		store.MarkPayloadStatus(parentRoot, envelope.Message.Payload.BlockHash, execution_client.PayloadStatusNone)
		status, found := store.GetRecentExecutionPayloadStatusByRoot(parentRoot)
		require.True(t, found)
		require.EqualValues(t, execution_client.PayloadStatusNone, status)
	}

	fullChild := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.GloasVersion)
	fullChild.Block.Slot = parent.Block.Slot + 1
	fullChild.Block.ParentRoot = parentRoot
	fullChild.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = parentBid.BlockHash
	emptyChild := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.GloasVersion)
	emptyChild.Block.Slot = parent.Block.Slot + 1
	emptyChild.Block.ParentRoot = parentRoot
	emptyChild.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = parentBid.ParentBlockHash

	stageCfg := &Cfg{
		beaconCfg:             beaconCfg,
		forkChoice:            store,
		indiciesDB:            mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		executionClient:       engine,
		gloasPayloadValidator: engine,
		emitter:               emitter,
	}
	return stageCfg, graph, parentRoot, fullChild, emptyChild, engine
}

func TestChainTipSyncVerifiesStoredGloasPayloadWhileBehind(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	headBlock := graph.parents[headRoot]
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))

	selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, headRoot, selectedRoot)
	require.True(t, cfg.forkChoice.HasEnvelope(headRoot))
	_, found := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(headRoot)
	require.False(t, found)

	targetSlot := headBlock.Block.Slot + 1
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err = chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot - 1, targetSlot: targetSlot})

		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
	require.Equal(t, 1, engine.newPayloadCalls)
	require.True(t, cfg.forkChoice.IsPayloadVerified(headRoot))
}

// expiringContext is expired, but contexts derived from it are never notified.
type expiringContext struct {
	context.Context
	done chan struct{}
}

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *expiringContext) AfterFunc(func()) func() bool { return func() bool { return false } }

func TestChainTipSyncReportsTimeoutWhenFetchEndsFirst(t *testing.T) {
	cfg, graph, headRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	targetSlot := graph.parents[headRoot].Block.Slot + 2
	synctest.Test(t, func(t *testing.T) {
		ctx := &expiringContext{Context: context.Background(), done: make(chan struct{})}
		fetch := &chainTipFetch{
			blocks: make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]),
			cancel: func() {},
		}
		cfg.pendingTipFetch = fetch
		time.AfterFunc(time.Second, func() {
			close(ctx.done)
			close(fetch.blocks)
		})

		started := time.Now()
		err := chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot - 1, targetSlot: targetSlot})

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(started), chainTipTimeout)
	})
}

func TestChainTipSyncRecoversExecutionWhileSafeUpdatePending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
		headBlock := graph.parents[headRoot]
		delete(graph.parents, headRoot)
		graph.insertOnAdd = true
		require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))

		selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
		require.NoError(t, err)
		require.Equal(t, headRoot, selectedRoot)
		require.True(t, cfg.forkChoice.HasEnvelope(headRoot))
		_, found := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(headRoot)
		require.False(t, found)

		cfg.safeUpdatePending = true
		cfg.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, cfg.beaconCfg)
		cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), &chainTipBatchEnvelopeSentinel{}, cfg.beaconCfg, cfg.ethClock)
		engine.supportInsertion = true
		collector := &gloasCollectorTest{}
		cfg.blockCollector = collector
		args := Args{seenSlot: headBlock.Block.Slot, targetSlot: headBlock.Block.Slot + 1}
		for i, status := range []execution_client.PayloadStatus{execution_client.PayloadStatusNone, execution_client.PayloadStatusValidated} {
			engine.payloadStatus = status
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			err := chainTipSync(ctx, log.Root(), cfg, args)
			cancel()

			require.NoError(t, err, "retry publication without waiting for another block")
			require.Equal(t, i+1, engine.newPayloadCalls)
			require.Equal(t, i+1, collector.flushCalls)
			require.True(t, cfg.safeUpdatePending, "only an accepted fork-choice update clears the pending wake")
			require.Equal(t, status == execution_client.PayloadStatusValidated, cfg.forkChoice.IsPayloadVerified(headRoot))
		}
	})
}

func TestForwardSyncReplayMakesGloasPayloadAvailableForHeadSelection(t *testing.T) {
	cfg, graph, parentRoot, fullChild, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.supportInsertion = true
	parent := graph.parents[parentRoot]
	envelope := graph.envelopes[parentRoot]
	delete(graph.parents, parentRoot)
	delete(graph.envelopes, parentRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), parent, false, false, false))
	require.NoError(t, processDownloadedGloasEnvelope(
		t.Context(),
		log.Root(),
		cfg.forkChoice,
		&gloasCollectorTest{},
		parent.Block,
		parentRoot,
		envelope,
		true,
		shouldValidateForwardSyncPayload(cfg, true),
		false,
	))
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), fullChild, false, false, false))
	fullChildRoot, err := fullChild.Block.HashSSZ()
	require.NoError(t, err)

	selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash(fullChildRoot), selectedRoot)
	require.Zero(t, engine.newPayloadCalls)
	require.False(t, cfg.forkChoice.IsPayloadVerified(parentRoot))
}

func TestChainTipSyncDoesNotVerifyStoredGloasPayloadWhileExecutionEngineIsBusy(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	headBlock := graph.parents[headRoot]
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	engine.notReady = true

	targetSlot := headBlock.Block.Slot + 1
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot - 1, targetSlot: targetSlot})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, engine.newPayloadCalls)
}

func TestVerifyUnverifiedGloasPayloadsDoesNotRecordInterruptedCallAsVerdict(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	headBlock := graph.parents[headRoot]
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		cancel()
		return execution_client.PayloadStatusNone, ctx.Err()
	}
	cfg.gloasVerificationCursor = headRoot
	// Through the store's own admission, which classifies the interrupted call.
	cfg.gloasPayloadValidator = cfg.forkChoice

	verifyUnverifiedGloasPayloads(ctx, cfg)

	require.Equal(t, 1, engine.newPayloadCalls)
	_, found := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(headRoot)
	require.False(t, found)
	require.False(t, graph.IsPayloadUnavailable(headRoot))
	require.Empty(t, cfg.forkChoice.DrainPendingELPayloads())
	require.Equal(t, headRoot, cfg.gloasVerificationCursor)

	engine.newPayloadFn = nil
	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 2, engine.newPayloadCalls)
	require.True(t, cfg.forkChoice.IsPayloadVerified(headRoot))
	require.Zero(t, cfg.gloasVerificationCursor)
}

func TestVerifyUnverifiedGloasPayloadsRejectsBlobMismatch(t *testing.T) {
	cfg, graph, headRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	headBlock := graph.parents[headRoot]
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return execution_client.PayloadStatusInvalidated, misc.ErrMismatchBlobHashes
	}
	pending := forkchoice.PendingELPayload{Block: headBlock, Envelope: graph.envelopes[headRoot]}
	cfg.forkChoice.RequeuePendingELPayload(pending)

	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	drainPendingGloasPayloads(t.Context(), cfg)

	require.Equal(t, 1, engine.newPayloadCalls)
	require.False(t, cfg.forkChoice.HasEnvelope(headRoot))
	require.False(t, graph.IsBlockInvalid(headRoot))
	require.True(t, graph.IsPayloadUnavailable(headRoot))
	_, found := cfg.forkChoice.GetRecentExecutionPayloadStatus(pending.Envelope.Message.Payload.BlockHash)
	require.False(t, found)
	cfg.forkChoice.RequeuePendingELPayload(pending)
	require.Empty(t, cfg.forkChoice.DrainPendingELPayloads())
	roots, _ := determineParentEnvelopeRoots(cfg, []*cltypes.SignedBeaconBlock{child})
	require.Empty(t, roots)
}

// Below the EL's validation depth the sweep still sends the payload to the EL, which inserts it, and
// then stops at that root while it stays below the depth.
func TestVerifyUnverifiedGloasPayloadsAsksTheELOnceBelowItsValidationDepth(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.payloadStatus = execution_client.PayloadStatusNotValidated
	headBlock := graph.parents[headRoot]
	const number = 10
	graph.envelopes[headRoot].Message.Payload.BlockNumber = number
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	cfg.gloasVerificationCursor = headRoot
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: number + 1}

	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 1, engine.newPayloadCalls)
	status, found := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(headRoot)
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
	require.Empty(t, cfg.forkChoice.DrainPendingELPayloads())
	require.Contains(t, cfg.gloasSkippedValidation, headRoot)

	// A later pass stops at the root without reading it again, also when the EL head cannot be read.
	reads := graph.envReads[headRoot]
	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, unknown: true}
	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	require.Equal(t, reads, graph.envReads[headRoot])
	require.Equal(t, 1, engine.newPayloadCalls)
	require.Contains(t, cfg.gloasSkippedValidation, headRoot)

	// The depth follows the EL head; once the payload is back above it, the root is checked again.
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: number}
	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	require.Equal(t, 2, engine.newPayloadCalls)
	require.NotContains(t, cfg.gloasSkippedValidation, headRoot)
}

// Only the EL's own NotValidated answer is final below the depth. An error answer for a root already
// recorded NotValidated keeps that status, but the payload is requeued and checked again.
func TestVerifyUnverifiedGloasPayloadsRetriesAnErrorBelowTheELValidationDepth(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return execution_client.PayloadStatusNone, errors.New("insert failed")
	}
	headBlock := graph.parents[headRoot]
	payload := graph.envelopes[headRoot].Message.Payload
	const number = 10
	payload.BlockNumber = number
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	cfg.forkChoice.RecordGloasPayloadResult(headRoot, payload, execution_client.PayloadStatusNotValidated, nil)
	cfg.gloasVerificationCursor = headRoot
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: number + 1}

	verifyUnverifiedGloasPayloads(t.Context(), cfg)
	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 2, engine.newPayloadCalls)
	require.NotContains(t, cfg.gloasSkippedValidation, headRoot)
	require.NotEmpty(t, cfg.forkChoice.DrainPendingELPayloads())
}

// An EL head at the first blocks validates every block: a known zero depth checks a remembered root
// again, where an unreadable head keeps it.
func TestVerifyUnverifiedGloasPayloadsChecksARememberedRootAtAKnownZeroDepth(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.payloadStatus = execution_client.PayloadStatusNotValidated
	headBlock := graph.parents[headRoot]
	payload := graph.envelopes[headRoot].Message.Payload
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	cfg.gloasSkippedValidation = map[common.Hash]skippedValidation{headRoot: {slot: headBlock.Block.Slot, blockNumber: payload.BlockNumber}}
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine}

	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 1, engine.newPayloadCalls)
	require.NotContains(t, cfg.gloasSkippedValidation, headRoot)
}

// A selected head remembered below the depth is not sent again while the cursor walks its ancestors.
func TestVerifyUnverifiedGloasPayloadsSkipsARememberedSelectedHead(t *testing.T) {
	cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusNotValidated, false)
	parent := graph.parents[parentRoot]
	parentEnvelope := graph.envelopes[parentRoot]
	delete(graph.parents, parentRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), parent, false, false, false))
	cfg.forkChoice.MarkPayloadStatus(parentRoot, parentEnvelope.Message.Payload.BlockHash, execution_client.PayloadStatusValidated)
	childPayloadHash := common.Hash{2}
	child.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = childPayloadHash
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	encoded, err := parentEnvelope.EncodeSSZ(nil)
	require.NoError(t, err)
	childEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg.beaconCfg)}
	require.NoError(t, childEnvelope.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	childEnvelope.Message.BeaconBlockRoot = childRoot
	childEnvelope.Message.Payload.BlockHash = childPayloadHash
	graph.envelopes[childRoot] = childEnvelope
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), child, false, false, false))
	cfg.gloasVerificationHead = childRoot
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: 1 << 30}
	cfg.gloasSkippedValidation = map[common.Hash]skippedValidation{childRoot: {slot: child.Block.Slot, blockNumber: childEnvelope.Message.Payload.BlockNumber}}

	for range 3 {
		cfg.gloasVerificationCursor = parentRoot
		verifyUnverifiedGloasPayloads(t.Context(), cfg)
	}

	require.Zero(t, engine.newPayloadCalls)
	require.Zero(t, graph.envReads[childRoot])
}

// A remembered root does not prove that its ancestors reached the EL, for example after a batch was
// interrupted on an ancestor. The sweep skips only the remembered root and walks on.
func TestVerifyUnverifiedGloasPayloadsWalksPastARememberedRoot(t *testing.T) {
	cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusNotValidated, false)
	parent := graph.parents[parentRoot]
	parentEnvelope := graph.envelopes[parentRoot]
	delete(graph.parents, parentRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), parent, false, false, false))
	cfg.forkChoice.MarkPayloadStatus(parentRoot, parentEnvelope.Message.Payload.BlockHash, execution_client.PayloadStatusNotValidated)
	childPayloadHash := common.Hash{2}
	child.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = childPayloadHash
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	encoded, err := parentEnvelope.EncodeSSZ(nil)
	require.NoError(t, err)
	childEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg.beaconCfg)}
	require.NoError(t, childEnvelope.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	childEnvelope.Message.BeaconBlockRoot = childRoot
	childEnvelope.Message.Payload.BlockHash = childPayloadHash
	graph.envelopes[childRoot] = childEnvelope
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), child, false, false, false))
	selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash(childRoot), selectedRoot)
	cfg.gloasVerificationHead = childRoot
	cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: 1 << 30}
	cfg.gloasSkippedValidation = map[common.Hash]skippedValidation{childRoot: {slot: child.Block.Slot, blockNumber: childEnvelope.Message.Payload.BlockNumber}}

	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 1, engine.newPayloadCalls, "the parent reached the EL")
	require.Equal(t, 1, graph.envReads[parentRoot])
	require.Zero(t, graph.envReads[childRoot], "the remembered root is not read")
}

// The roots recorded below the EL's validation depth are forgotten once finalized.
func TestVerifyUnverifiedGloasPayloadsPrunesSkippedRootsAtFinalization(t *testing.T) {
	cfg, _, _, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	finalizedSlot := cfg.forkChoice.FinalizedSlot()
	finalized, live := common.Hash{0xf1}, common.Hash{0xf2}
	cfg.gloasSkippedValidation = map[common.Hash]skippedValidation{
		finalized: {slot: finalizedSlot},
		live:      {slot: finalizedSlot + 1},
	}

	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.NotContains(t, cfg.gloasSkippedValidation, finalized)
	require.Contains(t, cfg.gloasSkippedValidation, live)
}

func TestVerifyUnverifiedGloasPayloadsChecksDirectExtensionWithEmptyCursor(t *testing.T) {
	cfg, graph, oldHeadRoot, newHead, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	oldHead := graph.parents[oldHeadRoot]
	oldEnvelope := graph.envelopes[oldHeadRoot]
	delete(graph.parents, oldHeadRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), oldHead, false, false, false))
	cfg.forkChoice.MarkPayloadStatus(oldHeadRoot, oldEnvelope.Message.Payload.BlockHash, execution_client.PayloadStatusValidated)

	newPayloadHash := common.Hash{2}
	newHead.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = newPayloadHash
	newHeadRoot, err := newHead.Block.HashSSZ()
	require.NoError(t, err)
	encodedEnvelope, err := oldEnvelope.EncodeSSZ(nil)
	require.NoError(t, err)
	newEnvelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg.beaconCfg)}
	require.NoError(t, newEnvelope.DecodeSSZ(encodedEnvelope, int(clparams.GloasVersion)))
	newEnvelope.Message.BeaconBlockRoot = newHeadRoot
	newEnvelope.Message.Payload.BlockHash = newPayloadHash
	graph.envelopes[newHeadRoot] = newEnvelope
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), newHead, false, false, false))
	selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash(newHeadRoot), selectedRoot)

	cfg.gloasVerificationHead = oldHeadRoot
	verifyUnverifiedGloasPayloads(t.Context(), cfg)

	require.Equal(t, 1, engine.newPayloadCalls)
	require.True(t, cfg.forkChoice.IsPayloadVerified(newHeadRoot))
}

func TestChainTipSyncReverifiesHeadEnvelopeReceivedAtTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
		headBlock := graph.parents[headRoot]
		envelope := graph.envelopes[headRoot]
		delete(graph.parents, headRoot)
		graph.insertOnAdd = true
		require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
		delete(graph.envelopes, headRoot)
		peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
		cfg.rpc = peerRPC
		engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			if engine.newPayloadCalls == 1 {
				return execution_client.PayloadStatusNone, errors.New("engine unavailable")
			}
			return execution_client.PayloadStatusValidated, nil
		}

		selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
		require.NoError(t, err)
		require.Equal(t, headRoot, selectedRoot)
		require.False(t, cfg.forkChoice.HasEnvelope(headRoot))

		targetSlot := headBlock.Block.Slot
		err = chainTipSync(t.Context(), log.Root(), cfg, Args{seenSlot: targetSlot, targetSlot: targetSlot})

		require.NoError(t, err)
		require.Equal(t, 1, sentinel.calls)
		require.Equal(t, 2, engine.newPayloadCalls)
		require.True(t, cfg.forkChoice.IsPayloadVerified(headRoot))
	})
}

func TestSelectedHeadAndFetchAndApplyBanBidMismatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(context.Context, *Cfg, common.Hash, *cltypes.SignedBeaconBlock)
	}{
		{name: "fetch and apply", run: func(ctx context.Context, cfg *Cfg, headRoot common.Hash, _ *cltypes.SignedBeaconBlock) {
			fetchAndApplyEnvelopes(ctx, ctx, cfg, [][32]byte{headRoot})
		}},
		{name: "selected head", run: func(ctx context.Context, cfg *Cfg, _ common.Hash, headBlock *cltypes.SignedBeaconBlock) {
			targetSlot := headBlock.Block.Slot
			_ = chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot, targetSlot: targetSlot})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg, graph, headRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
				headBlock := graph.parents[headRoot]
				envelope := graph.envelopes[headRoot]
				delete(graph.parents, headRoot)
				graph.insertOnAdd = true
				require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
				delete(graph.envelopes, headRoot)
				peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, mismatchedEnvelope(t, cfg.beaconCfg, envelope))
				cfg.rpc = peerRPC
				ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
				defer cancel()

				tc.run(ctx, cfg, headRoot, headBlock)

				synctest.Wait()
				sentinel.requireBans(t, "envelope-peer")
			})
		})
	}
}

func newChainTipBatchEnvelopeRPC(t *testing.T, cfg *clparams.BeaconChainConfig, envelope *cltypes.SignedExecutionPayloadEnvelope) (*rpc.BeaconRpcP2P, *chainTipBatchEnvelopeSentinel) {
	t.Helper()

	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	sentinel := &chainTipBatchEnvelopeSentinel{response: encodeEnvelopeResponse(t, cfg, envelope)}
	return rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock), sentinel
}

func encodeEnvelopeResponse(t *testing.T, cfg *clparams.BeaconChainConfig, envelopes ...*cltypes.SignedExecutionPayloadEnvelope) []byte {
	t.Helper()

	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	var response bytes.Buffer
	for i, envelope := range envelopes {
		if i > 0 {
			require.NoError(t, response.WriteByte(0))
		}
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
	}
	return response.Bytes()
}

func TestChainTipBatchReplayBudgetSkipsParentsWithUsableVerdict(t *testing.T) {
	for _, test := range []struct {
		name    string
		verdict execution_client.PayloadStatus
	}{
		{name: "not validated", verdict: execution_client.PayloadStatusNotValidated},
		{name: "validated", verdict: execution_client.PayloadStatusValidated},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, graph, parentARoot, childA, _, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusValidated)
			parentA := graph.parents[parentARoot]
			parentB := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
			parentB.Block.Slot = parentA.Block.Slot
			parentB.Block.ParentRoot = parentA.Block.ParentRoot
			parentB.Block.Body.GetSignedExecutionPayloadBid().Message = parentA.Block.Body.GetSignedExecutionPayloadBid().Message.Copy()
			parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{2}
			parentBRoot, err := parentB.Block.HashSSZ()
			require.NoError(t, err)

			encodedEnvelope, err := graph.envelopes[parentARoot].EncodeSSZ(nil)
			require.NoError(t, err)
			envelopeB := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg.beaconCfg)}
			require.NoError(t, envelopeB.DecodeSSZ(encodedEnvelope, int(clparams.GloasVersion)))
			envelopeB.Message.BeaconBlockRoot = parentBRoot
			envelopeB.Message.Payload.BlockHash = parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
			graph.parents[parentBRoot] = parentB
			graph.envelopes[parentBRoot] = envelopeB
			cfg.forkChoice.MarkPayloadStatus(parentBRoot, envelopeB.Message.Payload.BlockHash, test.verdict)
			_, found := cfg.forkChoice.GetExecutionPayloadGasLimit(envelopeB.Message.Payload.BlockHash)
			require.False(t, found)

			childB := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
			childB.Block.Slot = parentB.Block.Slot + 1
			childB.Block.ParentRoot = parentBRoot
			childB.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
			childARoot, err := childA.Block.HashSSZ()
			require.NoError(t, err)
			childBRoot, err := childB.Block.HashSSZ()
			require.NoError(t, err)

			var replayedPayload common.Hash
			var replayBudget time.Duration
			engine.newPayloadFn = func(ctx context.Context, payload *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				replayedPayload = payload.BlockHash
				replayBudget = time.Until(deadline)
				return execution_client.PayloadStatusValidated, nil
			}

			seen := make(map[common.Hash]struct{})
			processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: childB.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{childA, childB}, seen, make(map[common.Hash]error))

			require.Equal(t, 1, engine.newPayloadCalls)
			require.Equal(t, graph.envelopes[parentARoot].Message.Payload.BlockHash, replayedPayload)
			require.Greater(t, replayBudget, gloasPayloadRetryBudget*3/4)
			require.Equal(t, 1, graph.added[common.Hash(childARoot)])
			require.Equal(t, 1, graph.added[common.Hash(childBRoot)])
		})
	}
}

func TestChainTipBatchReplayBudgetStopsAtTarget(t *testing.T) {
	cfg, graph, parentARoot, childA, _, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusValidated)
	parentA := graph.parents[parentARoot]
	parentB := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
	parentB.Block.Slot = parentA.Block.Slot
	parentB.Block.ParentRoot = parentA.Block.ParentRoot
	parentB.Block.Body.GetSignedExecutionPayloadBid().Message = parentA.Block.Body.GetSignedExecutionPayloadBid().Message.Copy()
	parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{2}
	parentBRoot, err := parentB.Block.HashSSZ()
	require.NoError(t, err)

	encodedEnvelope, err := graph.envelopes[parentARoot].EncodeSSZ(nil)
	require.NoError(t, err)
	envelopeB := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg.beaconCfg)}
	require.NoError(t, envelopeB.DecodeSSZ(encodedEnvelope, int(clparams.GloasVersion)))
	envelopeB.Message.BeaconBlockRoot = parentBRoot
	envelopeB.Message.Payload.BlockHash = parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
	graph.parents[parentBRoot] = parentB
	graph.envelopes[parentBRoot] = envelopeB
	cfg.forkChoice.MarkPayloadStatus(parentBRoot, envelopeB.Message.Payload.BlockHash, execution_client.PayloadStatusNone)

	childB := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
	childB.Block.Slot = childA.Block.Slot + 1
	childB.Block.ParentRoot = parentBRoot
	childB.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = parentB.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
	childARoot, err := childA.Block.HashSSZ()
	require.NoError(t, err)
	childBRoot, err := childB.Block.HashSSZ()
	require.NoError(t, err)

	var replayBudget time.Duration
	engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		replayBudget = time.Until(deadline)
		return execution_client.PayloadStatusValidated, nil
	}

	reachedTarget := processChainTipBatch(
		t.Context(), t.Context(),
		cfg,
		Args{targetSlot: childA.Block.Slot},
		[]*cltypes.SignedBeaconBlock{childA, childB},
		make(map[common.Hash]struct{}),
		make(map[common.Hash]error),
	)

	require.True(t, reachedTarget)
	require.Equal(t, 1, engine.newPayloadCalls)
	require.Greater(t, replayBudget, gloasPayloadRetryBudget*3/4)
	require.Equal(t, 1, graph.added[common.Hash(childARoot)])
	require.Zero(t, graph.added[common.Hash(childBRoot)])
}

func TestChainTipBatchRejectsFullChildOfRejectedAnchor(t *testing.T) {
	for _, test := range []struct {
		name            string
		alreadyRejected bool
		wantRequests    int
	}{
		{name: "already rejected", alreadyRejected: true},
		{name: "rejected during recovery", wantRequests: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
			anchor := graph.parentState
			bid := anchor.GetLatestExecutionPayloadBid().Copy()
			bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
			anchor.SetLatestExecutionPayloadBid(bid)
			store := newAnchorForkChoiceStore(t, cfg.beaconCfg, anchor, engine)
			anchorRoot := store.AnchorRoot()
			child.Block.ParentRoot = anchorRoot
			signTestBlock(t, anchor, testProposerKey(t), child)
			store.OnTick((child.Block.Slot + 1) * cfg.beaconCfg.SecondsPerSlot * 1000)
			if test.alreadyRejected {
				store.RejectEnvelope(anchorRoot)
			}
			envelope := graph.envelopes[parentRoot]
			envelope.Message.BeaconBlockRoot = anchorRoot
			key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
			require.NoError(t, err)
			signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
			peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
			cfg.rpc = peerRPC
			cfg.caplinConfig.DisabledCheckpointSync = true
			cfg.forkChoice = store
			cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
			cfg.chainTipRejections.lastLog = time.Now()
			root, err := child.Block.HashSSZ()
			require.NoError(t, err)
			seen := make(map[common.Hash]struct{})
			rejected := make(map[common.Hash]error)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			for range 2 {
				reachedTarget := processChainTipBatch(ctx, ctx, cfg, Args{targetSlot: child.Block.Slot}, []*cltypes.SignedBeaconBlock{child}, seen, rejected)

				require.False(t, reachedTarget)
				require.True(t, store.IsEnvelopeRejected(anchorRoot))
				require.ErrorIs(t, rejected[root], forkchoice.ErrBlockInvalid)
				require.ErrorContains(t, rejected[root], "parent execution payload envelope is rejected")
				require.Contains(t, seen, common.Hash(root))
				_, imported := store.GetHeader(root)
				require.False(t, imported)
				require.Zero(t, engine.newPayloadCalls)
				require.Equal(t, test.wantRequests, sentinel.calls)
			}
			require.Equal(t, 1, cfg.chainTipRejections.reasons["process block failed"].attempts)
		})
	}
}

func mismatchedEnvelope(t *testing.T, cfg *clparams.BeaconChainConfig, envelope *cltypes.SignedExecutionPayloadEnvelope) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	bad := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, bad.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	bad.Message.Payload.BlockHash[0]++
	return bad
}

func TestChainTipBatchBansPeerServingMismatchedParentEnvelope(t *testing.T) {
	t.Run("known block", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg, graph, parentRoot, fullChild, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
			peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, mismatchedEnvelope(t, cfg.beaconCfg, graph.envelopes[parentRoot]))
			cfg.rpc = peerRPC
			delete(graph.envelopes, parentRoot)
			fetchCtx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()

			processChainTipBatch(t.Context(), fetchCtx, cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{fullChild}, make(map[common.Hash]struct{}), make(map[common.Hash]error))

			sentinel.requireBans(t, "envelope-peer")
		})
	})

	t.Run("unknown block", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg, graph, parentRoot, _, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
			unknownRoot := common.Hash{0xde, 0xad}
			orphan := mismatchedEnvelope(t, cfg.beaconCfg, graph.envelopes[parentRoot])
			orphan.Message.BeaconBlockRoot = unknownRoot
			peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, orphan)
			cfg.rpc = peerRPC
			_, known := cfg.forkChoice.GetBlock(unknownRoot)
			require.False(t, known)
			fetchCtx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()

			validateBlock := network2.NewEnvelopeBlockValidator(cfg.beaconCfg, cfg.forkChoice.GetBlock)
			var validationErr error
			fetched := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
			fetchParentEnvelopes(fetchCtx, cfg, [][32]byte{unknownRoot}, fetched, make(map[common.Hash]string), func(envelope *cltypes.SignedExecutionPayloadEnvelope) error {
				validationErr = validateBlock(envelope)
				return validationErr
			}, cfg.rpc.BanPeerForInvalidData)

			require.Error(t, validationErr)
			require.NotContains(t, fetched, unknownRoot)
			sentinel.requireNoBans(t)
		})
	})
}

func TestChainTipBatchReplaysStoredParentPayload(t *testing.T) {
	t.Run("peer-fetched unavailable parent leaves full child unpersisted", func(t *testing.T) {
		cfg, graph, parentRoot, fullChild, _, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
		fullRoot, err := fullChild.Block.HashSSZ()
		require.NoError(t, err)
		envelope := graph.envelopes[parentRoot]
		peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
		cfg.rpc = peerRPC
		delete(graph.envelopes, parentRoot)
		seen := make(map[common.Hash]struct{})

		processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{fullChild}, seen, make(map[common.Hash]error))

		require.Equal(t, 1, sentinel.calls)
		require.Equal(t, 1, engine.newPayloadCalls)
		var storedSlot *uint64
		require.NoError(t, cfg.indiciesDB.View(t.Context(), func(tx kv.Tx) error {
			storedSlot, err = beacon_indicies.ReadBlockSlotByBlockRoot(tx, common.Hash(fullRoot))
			return err
		}))
		require.Nil(t, storedSlot)
		require.Zero(t, graph.added[common.Hash(fullRoot)])
		require.NotContains(t, seen, common.Hash(fullRoot))
	})

	t.Run("valid replay processes full child", func(t *testing.T) {
		cfg, graph, parentRoot, fullChild, _, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusValidated)
		fullRoot, err := fullChild.Block.HashSSZ()
		require.NoError(t, err)
		seen := make(map[common.Hash]struct{})

		reachedTarget := processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{fullChild}, seen, make(map[common.Hash]error))

		require.False(t, reachedTarget)
		require.Equal(t, 1, engine.newPayloadCalls)
		require.Equal(t, 1, graph.added[common.Hash(fullRoot)])
		require.Contains(t, seen, common.Hash(fullRoot))
		status, found := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(parentRoot)
		require.True(t, found)
		require.EqualValues(t, execution_client.PayloadStatusValidated, status)
	})

	t.Run("missing replay verdict preserves full child for retry", func(t *testing.T) {
		cfg, graph, _, fullChild, _, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
		fullRoot, err := fullChild.Block.HashSSZ()
		require.NoError(t, err)
		seen := make(map[common.Hash]struct{})

		processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{fullChild}, seen, make(map[common.Hash]error))

		require.Equal(t, 1, engine.newPayloadCalls)
		require.Zero(t, graph.added[common.Hash(fullRoot)])
		require.NotContains(t, seen, common.Hash(fullRoot))
	})

	for _, test := range []struct {
		name       string
		emptyFirst bool
	}{
		{name: "full then empty"},
		{name: "empty then full", emptyFirst: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, graph, _, fullChild, emptyChild, engine := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
			fullRoot, err := fullChild.Block.HashSSZ()
			require.NoError(t, err)
			emptyRoot, err := emptyChild.Block.HashSSZ()
			require.NoError(t, err)
			seen := make(map[common.Hash]struct{})
			blocks := []*cltypes.SignedBeaconBlock{fullChild, emptyChild}
			if test.emptyFirst {
				blocks = []*cltypes.SignedBeaconBlock{emptyChild, fullChild}
			}

			processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: fullChild.Block.Slot + 1}, blocks, seen, make(map[common.Hash]error))

			require.Equal(t, 1, engine.newPayloadCalls)
			require.Zero(t, graph.added[common.Hash(fullRoot)])
			require.Equal(t, 1, graph.added[common.Hash(emptyRoot)])
			require.NotContains(t, seen, common.Hash(fullRoot))
			require.Contains(t, seen, common.Hash(emptyRoot))
		})
	}
}

func TestStoredParentEnvelopesRestoresReadableParents(t *testing.T) {
	storedRoot := common.Hash{1}
	revokedRoot := common.Hash{2}
	transientRoot := common.Hash{3}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: storedRoot}}
	present := map[common.Hash]bool{
		storedRoot:    true,
		revokedRoot:   true,
		transientRoot: true,
	}

	got, storedRoots := storedParentEnvelopes(
		[][32]byte{storedRoot, revokedRoot, transientRoot},
		func(root common.Hash) bool { return present[root] },
		func(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
			if root == storedRoot {
				return envelope, nil
			}
			if root == transientRoot {
				return nil, context.DeadlineExceeded
			}
			present[root] = false
			return &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: common.Hash{9}}}, nil
		},
	)

	require.Equal(t, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{storedRoot: envelope}, got)
	require.Equal(t, map[common.Hash]struct{}{storedRoot: {}, transientRoot: {}}, storedRoots)
}

func TestStoredParentReplayRootsExcludeKnownAndIncludeTargetChildren(t *testing.T) {
	knownParent := common.Hash{1}
	unknownParent := common.Hash{2}
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	knownChild := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	knownChild.Block.ParentRoot = knownParent
	unknownChild := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	unknownChild.Block.ParentRoot = unknownParent
	knownChildRoot, err := knownChild.Block.HashSSZ()
	require.NoError(t, err)
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{
		knownParent:   {},
		unknownParent: {},
	}
	storedRoots := map[common.Hash]struct{}{knownParent: {}, unknownParent: {}}

	got := storedParentReplayRoots(
		[]*cltypes.SignedBeaconBlock{knownChild, unknownChild},
		^uint64(0),
		envelopes,
		storedRoots,
		func(common.Hash) *cltypes.SignedBeaconBlock { return parent },
		func(root common.Hash) bool { return root == common.Hash(knownChildRoot) },
		func(common.Hash) bool { return false },
	)

	require.Equal(t, map[common.Hash]struct{}{unknownParent: {}}, got)

	got = storedParentReplayRoots(
		[]*cltypes.SignedBeaconBlock{unknownChild},
		unknownChild.Block.Slot,
		envelopes,
		storedRoots,
		func(common.Hash) *cltypes.SignedBeaconBlock { return parent },
		func(common.Hash) bool { return false },
		func(common.Hash) bool { return false },
	)

	require.Equal(t, map[common.Hash]struct{}{unknownParent: {}}, got)
}

func TestStoredParentReplayRootsExcludeEmptyChildren(t *testing.T) {
	parent1 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent1.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{1}
	parent1Root, err := parent1.Block.HashSSZ()
	require.NoError(t, err)
	parent2 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent2.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{2}
	parent2Root, err := parent2.Block.HashSSZ()
	require.NoError(t, err)

	emptyChild := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	emptyChild.Block.ParentRoot = parent1Root
	emptyChild.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{3}
	knownFullChild := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	knownFullChild.Block.ParentRoot = parent1Root
	knownFullChild.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{1}
	knownFullChildRoot, err := knownFullChild.Block.HashSSZ()
	require.NoError(t, err)
	unknownFullChild := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	unknownFullChild.Block.ParentRoot = parent2Root
	unknownFullChild.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{2}

	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{
		common.Hash(parent1Root): {},
		common.Hash(parent2Root): {},
	}
	storedRoots := map[common.Hash]struct{}{
		common.Hash(parent1Root): {},
		common.Hash(parent2Root): {},
	}
	parents := map[common.Hash]*cltypes.SignedBeaconBlock{
		common.Hash(parent1Root): parent1,
		common.Hash(parent2Root): parent2,
	}
	parentBlock := func(root common.Hash) *cltypes.SignedBeaconBlock { return parents[root] }
	knownBlock := func(root common.Hash) bool { return root == common.Hash(knownFullChildRoot) }
	seenBlock := func(common.Hash) bool { return false }

	got := storedParentReplayRoots(
		[]*cltypes.SignedBeaconBlock{emptyChild, knownFullChild, parent2, unknownFullChild},
		^uint64(0),
		envelopes,
		storedRoots,
		parentBlock,
		knownBlock,
		seenBlock,
	)
	require.Equal(t, map[common.Hash]struct{}{common.Hash(parent2Root): {}}, got)

	got = storedParentReplayRoots(
		[]*cltypes.SignedBeaconBlock{emptyChild},
		^uint64(0),
		envelopes,
		storedRoots,
		parentBlock,
		knownBlock,
		seenBlock,
	)
	require.Empty(t, got)
}

func TestParentEnvelopeRequiredOnlyForFullBranch(t *testing.T) {
	parent := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	parent.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{1}
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{1}

	require.True(t, parentEnvelopeRequired(child, parent))
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{2}
	require.False(t, parentEnvelopeRequired(child, parent))
	require.False(t, parentEnvelopeRequired(nil, parent))
	require.False(t, parentEnvelopeRequired(child, nil))
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{1}
	require.False(t, parentEnvelopeNeedsRecovery(child, parent, true, execution_client.PayloadStatusValidated, true))
	require.False(t, parentEnvelopeNeedsRecovery(child, parent, true, execution_client.PayloadStatusNotValidated, true))
	require.True(t, parentEnvelopeNeedsRecovery(child, parent, true, execution_client.PayloadStatusNone, true))
	require.True(t, parentEnvelopeNeedsRecovery(child, parent, true, execution_client.PayloadStatusNone, false))
	require.False(t, parentEnvelopeNeedsRecovery(child, parent, true, execution_client.PayloadStatusInvalidated, true))
	require.False(t, parentEnvelopeNeedsRecovery(child, parent, false, execution_client.PayloadStatusInvalidated, true))
	require.True(t, parentEnvelopeNeedsRecovery(child, parent, false, execution_client.PayloadStatusNone, false))
}

func TestEnsureStoredParentPayloadAcceptedReplaysMissingVerdict(t *testing.T) {
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	payload.BlockHash = common.Hash{2}
	payload.GasLimit = 36_000_000
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	store := &storedParentPayloadTestStore{
		has:          true,
		status:       execution_client.PayloadStatusNone,
		statusFound:  true,
		block:        block,
		markRetained: true,
	}
	engine := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusNotValidated}
	cfg := &Cfg{
		beaconCfg:             &clparams.MainnetBeaconConfig,
		executionClient:       engine,
		gloasPayloadValidator: engine,
	}

	reason := ensureStoredParentPayloadAccepted(t.Context(), cfg, store, root, envelope)

	require.NoError(t, reason)
	require.Equal(t, 1, engine.newPayloadCalls)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, store.marked)
	require.Equal(t, payload.GasLimit, store.markedGas)
	require.Len(t, store.requeued, 1)
}

func TestEnsureStoredParentPayloadAcceptedDoesNotCacheBlobMismatch(t *testing.T) {
	cfg, graph, root, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusInvalidated, false)
	envelope := graph.envelopes[root]
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return execution_client.PayloadStatusInvalidated, misc.ErrMismatchBlobHashes
	}

	store := cfg.forkChoice
	require.ErrorIs(t, ensureStoredParentPayloadAccepted(t.Context(), cfg, store, root, envelope), misc.ErrMismatchBlobHashes)
	require.Error(t, ensureStoredParentPayloadAccepted(t.Context(), cfg, store, root, envelope))
	require.Equal(t, 1, engine.newPayloadCalls)
	require.True(t, store.IsEnvelopeRejected(root))
	_, known := store.GetRecentExecutionPayloadStatus(envelope.Message.Payload.BlockHash)
	require.False(t, known)
	require.Empty(t, store.DrainPendingELPayloads())
}

func TestEnsureStoredParentPayloadAcceptedRejectsInvalidVerdict(t *testing.T) {
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	store := &storedParentPayloadTestStore{
		has:         true,
		status:      execution_client.PayloadStatusInvalidated,
		statusFound: true,
		block:       cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion),
	}

	reason := ensureStoredParentPayloadAccepted(t.Context(), &Cfg{}, store, root, envelope)

	require.Error(t, reason)
	require.Empty(t, store.requeued)
}

func TestEnsureStoredParentPayloadAcceptedRestoresGasLimitForKnownVerdict(t *testing.T) {
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	payload.BlockHash = common.Hash{2}
	payload.GasLimit = 36_000_000
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	store := &storedParentPayloadTestStore{
		has:          true,
		status:       execution_client.PayloadStatusNotValidated,
		statusFound:  true,
		markRetained: true,
	}

	reason := ensureStoredParentPayloadAccepted(t.Context(), &Cfg{}, store, root, envelope)

	require.NoError(t, reason)
	require.Equal(t, payload.GasLimit, store.markedGas)
}

func TestEnsureStoredParentPayloadAcceptedWithoutExecutionClient(t *testing.T) {
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	store := &storedParentPayloadTestStore{
		has:          true,
		block:        cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion),
		markRetained: true,
	}

	reason := ensureStoredParentPayloadAccepted(t.Context(), &Cfg{}, store, root, envelope)

	require.NoError(t, reason)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, store.marked)
	require.Empty(t, store.requeued)
}

func TestStoredParentPayloadReplaySharesBudgetAndCachesResult(t *testing.T) {
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	store := &storedParentPayloadTestStore{
		has:          true,
		block:        cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion),
		markRetained: true,
	}
	replay := storedParentPayloadReplay{
		deadline: time.Now().Add(10 * time.Millisecond),
		results:  make(map[common.Hash]error),
	}
	engine := &testExecutionEngine{}
	engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		<-ctx.Done()
		return execution_client.PayloadStatusNone, ctx.Err()
	}
	cfg := &Cfg{
		beaconCfg:             &clparams.MainnetBeaconConfig,
		executionClient:       engine,
		gloasPayloadValidator: engine,
	}

	require.Error(t, replay.rejection(t.Context(), cfg, store, root, envelope, forkchoice.ErrIgnore))
	require.Error(t, replay.rejection(t.Context(), cfg, store, root, envelope, forkchoice.ErrIgnore))
	require.Equal(t, 1, engine.newPayloadCalls)
}

func TestStoredParentPayloadReplayReservesBudgetForLaterRoots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		firstRoot := common.Hash{1}
		secondRoot := common.Hash{2}
		firstPayload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
		firstPayload.BlockHash = common.Hash{3}
		secondPayload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
		secondPayload.BlockHash = common.Hash{4}
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
		firstStore := &storedParentPayloadTestStore{has: true, block: block, markRetained: true}
		secondStore := &storedParentPayloadTestStore{has: true, block: block, markRetained: true}
		validator := &orderedPayloadValidator{slow: firstPayload.BlockHash}
		// The slow first replay waits out its half of the budget; the second needs the
		// other half to survive scheduler delays on a loaded runner.
		replay := storedParentPayloadReplay{
			deadline:  time.Now().Add(time.Second),
			remaining: 2,
			results:   make(map[common.Hash]error),
		}
		cfg := &Cfg{
			beaconCfg:             &clparams.MainnetBeaconConfig,
			executionClient:       &testExecutionEngine{},
			gloasPayloadValidator: validator,
		}

		require.Error(t, replay.rejection(t.Context(), cfg, firstStore, firstRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: firstRoot,
			Payload:         firstPayload,
		}}, nil))
		require.NoError(t, replay.rejection(t.Context(), cfg, secondStore, secondRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: secondRoot,
			Payload:         secondPayload,
		}}, nil))
		require.Equal(t, []common.Hash{firstPayload.BlockHash, secondPayload.BlockHash}, validator.calls)
	})
}

func TestStoredParentPayloadReplayRejectsApplyFailure(t *testing.T) {
	root := common.Hash{1}
	store := &storedParentPayloadTestStore{has: true, markRetained: true}
	replay := storedParentPayloadReplay{deadline: time.Now(), remaining: 1, results: make(map[common.Hash]error)}

	reason := replay.rejection(
		t.Context(),
		&Cfg{},
		store,
		root,
		&cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
			BeaconBlockRoot: root,
			Payload:         cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig),
		}},
		forkchoice.ErrInvalidExecutionPayloadEnvelope,
	)

	require.ErrorIs(t, reason, forkchoice.ErrInvalidExecutionPayloadEnvelope)
	require.EqualValues(t, execution_client.PayloadStatusNone, store.marked)
	require.Zero(t, replay.remaining)
}

func TestStoredParentPayloadReplayWithoutVerdictKeepsStatus(t *testing.T) {
	const unchanged = execution_client.PayloadStatus(99)
	root := common.Hash{1}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &clparams.MainnetBeaconConfig)
	payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions(nil)
	payload.BlockHash = common.Hash{2}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		BeaconBlockRoot: root,
		Payload:         payload,
	}}
	newStore := func() *storedParentPayloadTestStore {
		return &storedParentPayloadTestStore{
			has:          true,
			block:        cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion),
			markRetained: true,
			marked:       unchanged,
		}
	}

	t.Run("exhausted budget", func(t *testing.T) {
		store := newStore()
		engine := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusValidated}
		cfg := &Cfg{beaconCfg: &clparams.MainnetBeaconConfig, executionClient: engine, gloasPayloadValidator: engine}
		replay := storedParentPayloadReplay{
			budget:    gloasPayloadRetryBudget,
			deadline:  time.Now().Add(-time.Millisecond),
			remaining: 1,
			results:   make(map[common.Hash]error),
		}

		require.Error(t, replay.rejection(t.Context(), cfg, store, root, envelope, forkchoice.ErrIgnore))
		require.Zero(t, engine.newPayloadCalls)
		require.Equal(t, unchanged, store.marked)
		require.Empty(t, store.requeued)
	})

	t.Run("deadline during validation", func(t *testing.T) {
		store := newStore()
		// The EL call goes through a real store's admission, which classifies the interrupted call.
		fixture, _, _, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
		engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			<-ctx.Done()
			return execution_client.PayloadStatusNone, ctx.Err()
		}
		cfg := &Cfg{beaconCfg: &clparams.MainnetBeaconConfig, executionClient: engine, gloasPayloadValidator: fixture.forkChoice}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()

		require.Error(t, ensureStoredParentPayloadAccepted(ctx, cfg, store, root, envelope))
		require.Equal(t, 1, engine.newPayloadCalls)
		require.Equal(t, unchanged, store.marked)
		require.Empty(t, store.requeued)
	})
}

// A stored parent below the EL's validation depth is sent to the EL, which inserts it, and is not
// requeued after its NotValidated answer.
func TestEnsureStoredParentPayloadAcceptedDoesNotRequeueBelowTheELValidationDepth(t *testing.T) {
	cfg, graph, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.payloadStatus = execution_client.PayloadStatusNotValidated
	envelope := graph.envelopes[headRoot]
	const number = 10
	envelope.Message.Payload.BlockNumber = number
	for _, tc := range []struct {
		name     string
		below    uint64
		requeued bool
	}{
		{name: "below the depth", below: number + 1},
		{name: "at the depth", below: number, requeued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &storedParentPayloadTestStore{has: true, block: graph.parents[headRoot], markRetained: true}
			calls := engine.newPayloadCalls
			cfg.executionClient = validationDepthEngine{testExecutionEngine: engine, below: tc.below}

			require.NoError(t, ensureStoredParentPayloadAccepted(t.Context(), cfg, store, headRoot, envelope))
			require.Equal(t, calls+1, engine.newPayloadCalls)
			require.EqualValues(t, execution_client.PayloadStatusNotValidated, store.marked)
			require.Equal(t, tc.requeued, len(store.requeued) == 1)
		})
	}
}

// The cause of a rejected block is passed on to the descendants that cannot attach, across
// batches of one run, instead of a bare missing parent.
func TestChainTipBatchPassesARejectionToDescendants(t *testing.T) {
	cfg, _, _, fullChild, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusInvalidated)
	fullRoot, err := fullChild.Block.HashSSZ()
	require.NoError(t, err)
	grandchild, grandchildRoot := newChildOnEmptyParent(t, cfg.beaconCfg, fullChild, fullChild.Block.Slot+1)
	greatGrandchild, greatGrandchildRoot := newChildOnEmptyParent(t, cfg.beaconCfg, grandchild, grandchild.Block.Slot+1)
	seen := make(map[common.Hash]struct{})
	rejected := make(map[common.Hash]error)
	args := Args{targetSlot: greatGrandchild.Block.Slot + 1}
	// A recent summary keeps the rejections aggregated, so the recorded labels can be read.
	cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
	cfg.chainTipRejections.lastLog = time.Now()

	processChainTipBatch(t.Context(), t.Context(), cfg, args, []*cltypes.SignedBeaconBlock{fullChild, grandchild}, seen, rejected)
	reason := rejected[common.Hash(fullRoot)]
	require.ErrorContains(t, reason, "parent payload invalid")
	require.Equal(t, reason, rejected[grandchildRoot])

	processChainTipBatch(t.Context(), t.Context(), cfg, args, []*cltypes.SignedBeaconBlock{greatGrandchild}, seen, rejected)
	require.Equal(t, reason, rejected[greatGrandchildRoot])

	replay := cfg.chainTipRejections.reasons["parent payload not accepted"]
	require.NotNil(t, replay)
	require.Equal(t, common.Hash(fullRoot), replay.lastErrRoot)
	missing := cfg.chainTipRejections.reasons["parent not in fork graph"]
	require.NotNil(t, missing)
	require.Equal(t, 2, missing.attempts)
	require.Equal(t, greatGrandchildRoot, missing.lastRoot)
	require.ErrorIs(t, missing.lastErr, reason)
}

func TestChainTipBatchPreservesTerminalParentError(t *testing.T) {
	for _, tc := range []struct {
		name           string
		rejectEnvelope bool
		wantError      string
	}{
		{name: "rejected envelope", rejectEnvelope: true, wantError: "parent execution payload envelope is rejected"},
		{name: "invalid payload", wantError: "parent execution payload is invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
			payloadHash := graph.envelopes[parentRoot].Message.Payload.BlockHash
			delete(graph.envelopes, parentRoot)
			if tc.rejectEnvelope {
				cfg.forkChoice.RejectEnvelope(parentRoot)
			} else {
				cfg.forkChoice.MarkPayloadInvalid(parentRoot, payloadHash)
			}
			childRoot, err := child.Block.HashSSZ()
			require.NoError(t, err)
			grandchild, grandchildRoot := newChildOnEmptyParent(t, cfg.beaconCfg, child, child.Block.Slot+1)
			cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
			cfg.chainTipRejections.lastLog = time.Now()
			seen := make(map[common.Hash]struct{})
			rejected := make(map[common.Hash]error)

			reachedTarget := processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: grandchild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{child, grandchild}, seen, rejected)

			require.False(t, reachedTarget)
			cause := rejected[childRoot]
			require.ErrorIs(t, cause, forkchoice.ErrBlockInvalid)
			require.ErrorContains(t, cause, tc.wantError)
			require.Equal(t, cause, rejected[grandchildRoot])
			require.Contains(t, seen, common.Hash(childRoot))
			_, imported := cfg.forkChoice.GetHeader(childRoot)
			require.False(t, imported)
			require.NotContains(t, cfg.chainTipRejections.reasons, errParentEnvelopeUnavailable.Error())
			for _, reason := range []string{"process block failed", "parent not in fork graph"} {
				summary := cfg.chainTipRejections.reasons[reason]
				require.NotNil(t, summary)
				require.ErrorIs(t, summary.lastErr, cause)
			}
			require.Zero(t, engine.newPayloadCalls)
		})
	}
}

func TestBusyEnvelopeBatchProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, graph, root, full, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
		parent, envelope := graph.parents[root], graph.envelopes[root]
		delete(graph.envelopes, root)
		cfg.rpc, _ = newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
		signTestBlock(t, graph.parentState, testProposerKey(t), full)

		// Hold one admission in the EL and fill the single waiter slot.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			<-ctx.Done()
			return execution_client.PayloadStatusNone, ctx.Err()
		}
		for range 2 {
			go func() {
				_ = cfg.forkChoice.ValidateExecutionPayloadEnvelopeForConsensus(ctx, envelope, false)
			}()
			synctest.Wait()
		}

		// A busy parent is not an import and must not trigger custody backfill.
		cfg.peerDas = das_mock_services.NewMockPeerDas(gomock.NewController(t))
		rejected := make(map[common.Hash]error)
		processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: full.Block.Slot + 1},
			[]*cltypes.SignedBeaconBlock{full}, make(map[common.Hash]struct{}), rejected)
		require.ErrorIs(t, rejected[rootOf(t, full)], forkchoice.ErrParentEnvelopePending)
		require.Empty(t, graph.added)

		cfg.peerDas = nil
		start := parent.Block.Slot - 1
		progress, imported, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), cfg, start, false,
			[]*cltypes.SignedBeaconBlock{parent}, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{root: envelope})
		require.NoError(t, err)
		require.Equal(t, start, progress)
		require.Equal(t, parent.Block.Slot, imported)
	})
}

func TestChainTipBatchDefersFullChildWhileParentBusy(t *testing.T) {
	cfg, graph, parentRoot, full, empty, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	parent := graph.parents[parentRoot]
	busy := forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy
	require.False(t, parentImportPending(cfg.forkChoice, full, parent, busy))
	delete(graph.envelopes, parentRoot)
	require.True(t, parentImportPending(cfg.forkChoice, full, parent, busy))
	require.False(t, parentImportPending(cfg.forkChoice, empty, parent, busy))
	require.False(t, parentImportPending(cfg.forkChoice, full, parent, nil))
}

// The fetched envelope of a FULL parent that is only in the batch is validated against that batch block.
func TestChainTipBatchImportsChildOfBatchParentWithPeerEnvelope(t *testing.T) {
	cfg, graph, parentRoot, fullChild, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	parent := graph.parents[parentRoot]
	delete(graph.parents, parentRoot)
	graph.insertOnAdd = true
	peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, graph.envelopes[parentRoot])
	cfg.rpc = peerRPC
	delete(graph.envelopes, parentRoot)
	signTestBlock(t, graph.parentState, testProposerKey(t), fullChild)
	fullRoot, err := fullChild.Block.HashSSZ()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	processChainTipBatch(ctx, ctx, cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{parent, fullChild}, make(map[common.Hash]struct{}), make(map[common.Hash]error))

	require.Equal(t, 1, graph.added[parentRoot])
	require.Equal(t, 1, graph.added[common.Hash(fullRoot)])
	require.Equal(t, 1, sentinel.calls)
}

// A parent envelope that no peer serves stalls the batch until its deadline; the child is reported
// under the missing envelope, not under the deadline that ended its processing.
func TestChainTipBatchReportsAParentEnvelopeNoPeerServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, graph, parentRoot, fullChild, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
		fullRoot, err := fullChild.Block.HashSSZ()
		require.NoError(t, err)
		delete(graph.envelopes, parentRoot)
		clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg.beaconCfg)
		cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), &chainTipBatchEnvelopeSentinel{}, cfg.beaconCfg, clock)
		cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
		cfg.chainTipRejections.lastLog = time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		rejected := make(map[common.Hash]error)

		processChainTipBatch(ctx, ctx, cfg, Args{targetSlot: fullChild.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{fullChild}, make(map[common.Hash]struct{}), rejected)

		require.ErrorIs(t, rejected[common.Hash(fullRoot)], errParentEnvelopeUnavailable)
		require.Contains(t, cfg.chainTipRejections.reasons, errParentEnvelopeUnavailable.Error())
		require.NotContains(t, cfg.chainTipRejections.reasons, "process block failed")
	})
}

func TestChainTipSyncFlushesCollectorWithStageContext(t *testing.T) {
	cfg, _, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.supportInsertion = true
	collector := &gloasCollectorTest{}
	cfg.blockCollector = collector
	header, ok := cfg.forkChoice.GetHeader(headRoot)
	require.True(t, ok)
	targetSlot := header.Slot + 1

	ctx, cancel := context.WithCancel(t.Context())
	_ = chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot, targetSlot: targetSlot})
	cancel()

	require.Equal(t, 1, collector.flushCalls)
	require.Error(t, collector.flushCtx.Err(), "the flush must stop with the stage context")
}

// A stop that lands before the flush skips it: the first engine call of a flush panics on the
// embedded EL when the context is already cancelled.
func TestChainTipSyncSkipsFlushWhenStopped(t *testing.T) {
	cfg, _, headRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	engine.supportInsertion = true
	collector := &gloasCollectorTest{}
	cfg.blockCollector = collector
	header, ok := cfg.forkChoice.GetHeader(headRoot)
	require.True(t, ok)
	targetSlot := header.Slot + 1

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_ = chainTipSync(ctx, log.Root(), cfg, Args{seenSlot: targetSlot, targetSlot: targetSlot})

	require.Zero(t, collector.flushCalls)
}

// A chain tip batch imports blocks and parent envelopes without checking their data, so it asks
// the custody backfill for the slots it imported, the parent whose envelope it handled included.
func TestChainTipBatchRequestsCustodyBackfillForImportedSlots(t *testing.T) {
	cfg, graph, parentRoot, child, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusValidated)
	parent := graph.parents[parentRoot]
	peerDas := das_mock_services.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().BackfillCustodyColumns(parent.Block.Slot, child.Block.Slot).Times(1)
	cfg.peerDas = peerDas

	processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: child.Block.Slot}, []*cltypes.SignedBeaconBlock{child}, make(map[common.Hash]struct{}), make(map[common.Hash]error))

	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, 1, graph.added[common.Hash(childRoot)])
}

// A batch that imports nothing asks for no backfill.
func TestChainTipBatchWithoutImportsRequestsNoCustodyBackfill(t *testing.T) {
	cfg, _, _, child, _, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusValidated)
	cfg.peerDas = das_mock_services.NewMockPeerDas(gomock.NewController(t)) // any call fails the test
	orphan := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
	orphan.Block.Slot = child.Block.Slot
	orphan.Block.ParentRoot = common.Hash{0xde, 0xad}

	processChainTipBatch(t.Context(), t.Context(), cfg, Args{targetSlot: orphan.Block.Slot}, []*cltypes.SignedBeaconBlock{orphan}, make(map[common.Hash]struct{}), make(map[common.Hash]error))
}

// newChildOnEmptyParent builds a block that does not build on the payload of its parent, so that no
// parent envelope is needed to import it.
func newChildOnEmptyParent(t *testing.T, beaconCfg *clparams.BeaconChainConfig, parent *cltypes.SignedBeaconBlock, slot uint64) (*cltypes.SignedBeaconBlock, common.Hash) {
	t.Helper()
	parentRoot, err := parent.Block.HashSSZ()
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.ParentRoot = parentRoot
	block.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = parent.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return block, root
}

const ancestorPeer = "orphan-peer"

type ancestorRequest struct {
	pid          string
	start, count uint64
}

// chainTipAncestorSentinel answers blocks_by_range sent to its one peer and nothing else.
type chainTipAncestorSentinel struct {
	chainTipBatchEnvelopeSentinel
	t        *testing.T
	clock    eth_clock.EthereumClock
	cfg      *clparams.BeaconChainConfig
	serve    func(call int, start, count uint64) []*cltypes.SignedBeaconBlock
	mu       sync.Mutex
	requests []ancestorRequest
	// onRequest runs once the request is recorded.
	onRequest func(ctx context.Context)
}

func (s *chainTipAncestorSentinel) SendPeerRequest(ctx context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wire := &cltypes.BeaconBlocksByRangeRequest{}
	require.NoError(s.t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(req.Data), wire, clparams.GloasVersion))
	s.mu.Lock()
	s.requests = append(s.requests, ancestorRequest{pid: req.Pid, start: wire.StartSlot, count: wire.Count})
	call := len(s.requests) - 1
	s.mu.Unlock()
	if s.onRequest != nil {
		s.onRequest(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Pid != ancestorPeer || s.serve == nil {
		return nil, errors.New("peer does not answer")
	}
	var response bytes.Buffer
	for i, block := range s.serve(call, wire.StartSlot, wire.Count) {
		digest, err := s.clock.ComputeForkDigest(block.Block.Slot / s.cfg.SlotsPerEpoch)
		require.NoError(s.t, err)
		if i > 0 {
			require.NoError(s.t, response.WriteByte(0))
		}
		require.NoError(s.t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
	}
	return &sentinelproto.ResponseData{Data: response.Bytes(), Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

// servingChain answers with the blocks of chain inside the requested range, at most limit of them when limit is not zero.
func servingChain(limit int, chain ...*cltypes.SignedBeaconBlock) func(int, uint64, uint64) []*cltypes.SignedBeaconBlock {
	return func(_ int, start, count uint64) []*cltypes.SignedBeaconBlock {
		var answer []*cltypes.SignedBeaconBlock
		for _, block := range chain {
			if block.Block.Slot >= start && block.Block.Slot < start+count && (limit == 0 || len(answer) < limit) {
				answer = append(answer, block)
			}
		}
		return answer
	}
}

type ancestorLookupFixture struct {
	t         *testing.T
	cfg       *Cfg
	graph     *chainTipBatchForkGraph
	engine    *testExecutionEngine
	sentinel  *chainTipAncestorSentinel
	parent    *cltypes.SignedBeaconBlock
	fullChild *cltypes.SignedBeaconBlock
}

// newAncestorLookupFixture imports one block, parent, at slot 64 above an anchor at slot 63.
func newAncestorLookupFixture(t *testing.T) *ancestorLookupFixture {
	t.Helper()
	f := newAncestorLookupFixtureWithoutParent(t)
	require.NoError(t, f.cfg.forkChoice.OnBlock(t.Context(), f.parent, false, false, false))
	return f
}

// newAncestorLookupFixtureWithoutParent is the fixture before parent is imported; fullChild builds on
// parent's payload.
func newAncestorLookupFixtureWithoutParent(t *testing.T) *ancestorLookupFixture {
	t.Helper()
	cfg, graph, parentRoot, fullChild, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	parent := graph.parents[parentRoot]
	delete(graph.parents, parentRoot)
	graph.insertOnAdd = true
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg.beaconCfg)
	sentinel := &chainTipAncestorSentinel{t: t, clock: clock, cfg: cfg.beaconCfg}
	cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg.beaconCfg, clock)
	cfg.ethClock = clock
	return &ancestorLookupFixture{t: t, cfg: cfg, graph: graph, engine: engine, sentinel: sentinel, parent: parent, fullChild: fullChild}
}

func (f *ancestorLookupFixture) child(parent *cltypes.SignedBeaconBlock, slot uint64) (*cltypes.SignedBeaconBlock, common.Hash) {
	return newChildOnEmptyParent(f.t, f.cfg.beaconCfg, parent, slot)
}

// linearBranch includes the tip even when the last step is shorter.
func (f *ancestorLookupFixture) linearBranch(first, tip, step uint64) []*cltypes.SignedBeaconBlock {
	f.t.Helper()
	require.Greater(f.t, first, f.parent.Block.Slot)
	require.LessOrEqual(f.t, first, tip)
	require.Positive(f.t, step)
	var branch []*cltypes.SignedBeaconBlock
	parent := f.parent
	for slot := first; ; slot = min(slot+step, tip) {
		parent, _ = f.child(parent, slot)
		branch = append(branch, parent)
		if slot == tip {
			return branch
		}
	}
}

func (f *ancestorLookupFixture) tickTo(slot uint64) {
	f.cfg.forkChoice.OnTick(slot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
}

func (f *ancestorLookupFixture) pinCurrentSlot(slot *uint64) {
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(f.t))
	clock.EXPECT().GetCurrentSlot().DoAndReturn(func() uint64 { return *slot }).AnyTimes()
	f.cfg.ethClock = clock
}

func (f *ancestorLookupFixture) listen(targetSlot uint64, batches ...[]*cltypes.SignedBeaconBlock) error {
	f.t.Helper()
	respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], len(batches))
	for _, batch := range batches {
		respCh <- &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: batch, Peer: ancestorPeer}
	}
	ctx, cancel := context.WithTimeout(f.t.Context(), 2*time.Second)
	defer cancel()
	return listenToIncomingBlocksUntilANewBlockIsReceived(ctx, ctx, log.Root(), f.cfg, Args{targetSlot: targetSlot}, respCh, make(chan error))
}

// process runs one batch from the serving peer through the lookup and the import, as the chain tip loop does.
func (f *ancestorLookupFixture) process(targetSlot uint64, rejected map[common.Hash]error, batch ...*cltypes.SignedBeaconBlock) bool {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.t.Context(), 2*time.Second)
	defer cancel()
	served := &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: batch, Peer: ancestorPeer}
	return processChainTipBatch(ctx, ctx, f.cfg, Args{targetSlot: targetSlot}, withMissingAncestors(ctx, f.cfg, served, rejected), make(map[common.Hash]struct{}), rejected)
}

// The peer that served a block whose parent is unknown is asked for the slots below it, and the
// ancestors it returns are imported before the block.
func TestChainTipSyncImportsAnOrphanAfterFetchingItsAncestorsFromItsPeer(t *testing.T) {
	f := newAncestorLookupFixture(t)
	require.EqualValues(t, 63, f.cfg.forkChoice.AnchorSlot())
	require.EqualValues(t, 64, f.parent.Block.Slot)
	middle, middleRoot := f.child(f.parent, 65)
	tip, tipRoot := f.child(middle, 66)
	f.sentinel.serve = servingChain(0, middle)
	f.tickTo(tip.Block.Slot)

	err := f.listen(tip.Block.Slot, []*cltypes.SignedBeaconBlock{tip})

	require.NoError(t, err)
	require.Equal(t, 1, f.graph.added[middleRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
	require.Equal(t, []ancestorRequest{{pid: ancestorPeer, start: 64, count: 2}}, f.sentinel.requests)
	require.Zero(t, f.sentinel.calls, "the request must not go to a random peer")
}

// The fetched branch is a branch like any other: it takes the head once it outweighs the node's own.
func TestChainTipBatchSwitchesHeadToTheHeavierFetchedBranch(t *testing.T) {
	f := newAncestorLookupFixture(t)
	own, ownRoot := f.child(f.parent, 65)
	middle, _ := f.child(f.parent, 66)
	tip, tipRoot := f.child(middle, 67)
	f.tickTo(tip.Block.Slot)
	require.NoError(t, f.cfg.forkChoice.OnBlock(t.Context(), own, false, false, false))
	vote := func(root common.Hash, slot uint64) common.Hash {
		f.cfg.forkChoice.ProcessAttestingIndicies(&solid.Attestation{
			Data: &solid.AttestationData{Slot: slot, BeaconBlockRoot: root},
		}, []uint64{0})
		head, _, err := f.cfg.forkChoice.GetHead(nil)
		require.NoError(t, err)
		return head
	}
	require.Equal(t, ownRoot, vote(ownRoot, own.Block.Slot))
	f.sentinel.serve = servingChain(0, middle)

	require.NoError(t, f.listen(tip.Block.Slot, []*cltypes.SignedBeaconBlock{tip}))

	require.Contains(t, f.graph.added, tipRoot)
	head, _, err := f.cfg.forkChoice.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, ownRoot, head, "the fetched branch has no votes yet")
	f.tickTo(tip.Block.Slot + 1)
	require.Equal(t, tipRoot, vote(tipRoot, tip.Block.Slot))
}

func TestChainTipAncestorLookupLinksAForkRootedAtTheAnchor(t *testing.T) {
	f := newAncestorLookupFixture(t)
	anchorRoot := f.parent.Block.ParentRoot
	_, anchorHasBlock := f.cfg.forkChoice.GetBlock(anchorRoot)
	_, anchorHasHeader := f.cfg.forkChoice.GetHeader(anchorRoot)
	require.False(t, anchorHasBlock)
	require.True(t, anchorHasHeader)
	fork, _ := f.child(f.parent, f.parent.Block.Slot+1)
	fork.Block.ParentRoot = anchorRoot
	forkRoot, err := fork.Block.HashSSZ()
	require.NoError(t, err)
	tip, tipRoot := f.child(fork, fork.Block.Slot+1)
	f.sentinel.serve = servingChain(0, fork)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Equal(t, 1, f.graph.added[forkRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
}

func TestChainTipAncestorLookupImportsOnlyTheBlocksLinkedToTheOrphan(t *testing.T) {
	f := newAncestorLookupFixture(t)
	unrelated, unrelatedRoot := f.child(f.parent, 65)
	missing, missingRoot := f.child(f.parent, 66)
	tip, tipRoot := f.child(missing, 67)
	f.sentinel.serve = servingChain(0, unrelated, missing)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Equal(t, 1, f.graph.added[missingRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
	require.NotContains(t, f.graph.added, unrelatedRoot)
}

// Fork choice admits blocks above the first slot of the finalized epoch, not above its last slot.
func TestChainTipAncestorLookupStartsRightAboveTheFinalizedEpochStart(t *testing.T) {
	for name, tc := range map[string]struct {
		orphanSlotsAboveFinalizedStart uint64
		windowWouldUnderflow           bool
		justifiedEpoch                 uint64
	}{
		"an orphan above the window":                 {10, false, 7},
		"a one slot window":                          {2, true, 7},
		"a window that would underflow":              {4, true, 7},
		"a justified checkpoint above the finalized": {10, false, 8},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			noAnchorFloor := uint64(0)
			f.graph.anchorSlot = &noAnchorFloor
			finalized := f.cfg.forkChoice.FinalizedCheckpoint()
			require.EqualValues(t, 7, finalized.Epoch)
			finalizedStart := finalized.Epoch * f.cfg.beaconCfg.SlotsPerEpoch
			orphan := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
			orphan.Block.Slot = finalizedStart + tc.orphanSlotsAboveFinalizedStart
			orphan.Block.ParentRoot = common.Hash{0xde, 0xad}
			require.Equal(t, tc.windowWouldUnderflow, orphan.Block.Slot < uint64(ancestorLookupWindow))
			if tc.justifiedEpoch != finalized.Epoch {
				parentRoot, err := f.parent.Block.HashSSZ()
				require.NoError(t, err)
				f.graph.parentState.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: tc.justifiedEpoch, Root: parentRoot})
				justifying, _ := f.child(f.parent, (tc.justifiedEpoch+1)*f.cfg.beaconCfg.SlotsPerEpoch)
				f.tickTo(justifying.Block.Slot + 1)
				require.NoError(t, f.cfg.forkChoice.OnBlock(t.Context(), justifying, false, false, false))
			}
			require.Equal(t, tc.justifiedEpoch, f.cfg.forkChoice.JustifiedCheckpoint().Epoch)
			f.sentinel.serve = servingChain(0)

			f.process(orphan.Block.Slot, make(map[common.Hash]error), orphan)

			require.Equal(t, []ancestorRequest{{pid: ancestorPeer, start: finalizedStart + 1, count: tc.orphanSlotsAboveFinalizedStart - 1}}, f.sentinel.requests)
		})
	}
}

// No slot is left to ask for when the orphan is at or right above the anchor, such as the anchor
// block itself.
func TestChainTipAncestorLookupAsksNothingWhenTheWindowIsEmpty(t *testing.T) {
	for name, slotAboveAnchor := range map[string]uint64{"at the anchor": 0, "right above the anchor": 1} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			orphan := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
			orphan.Block.Slot = f.cfg.forkChoice.AnchorSlot() + slotAboveAnchor
			orphan.Block.ParentRoot = common.Hash{0xde, 0xad}
			f.tickTo(f.parent.Block.Slot)

			f.process(orphan.Block.Slot, make(map[common.Hash]error), orphan)

			require.Empty(t, f.sentinel.requests)
		})
	}
}

func TestChainTipAncestorLookupDropsAResponseOutsideTheRange(t *testing.T) {
	const orphanSlot = 200
	for name, servedSlots := range map[string][]uint64{
		"below the range":        {100},
		"at the orphan slot":     {orphanSlot},
		"ending above the range": {orphanSlot - 1, orphanSlot + 1},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			served, servedRoot := f.child(f.parent, servedSlots[0])
			response := []*cltypes.SignedBeaconBlock{served}
			for _, slot := range servedSlots[1:] {
				block, _ := f.child(served, slot)
				response = append(response, block)
			}
			tip, tipRoot := f.child(served, orphanSlot)
			f.sentinel.serve = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock { return response }
			f.tickTo(tip.Block.Slot)
			rejected := make(map[common.Hash]error)

			f.process(tip.Block.Slot, rejected, tip)

			require.Equal(t, []ancestorRequest{{pid: ancestorPeer, start: 136, count: maxChainTipRequestCount}}, f.sentinel.requests)
			require.NotContains(t, f.graph.added, servedRoot)
			require.NotContains(t, f.graph.added, tipRoot)
			require.Contains(t, rejected, tipRoot)
		})
	}
}

func TestChainTipAncestorLookupDropsAResponseWithSlotsNotIncreasing(t *testing.T) {
	for name, order := range map[string][]int{"descending": {1, 0}, "repeated": {0, 0, 1}, "repeated after the first": {0, 1, 1}} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			first, firstRoot := f.child(f.parent, 65)
			second, secondRoot := f.child(first, 66)
			tip, tipRoot := f.child(second, 67)
			ancestors := []*cltypes.SignedBeaconBlock{first, second}
			f.sentinel.serve = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock {
				var answer []*cltypes.SignedBeaconBlock
				for _, i := range order {
					answer = append(answer, ancestors[i])
				}
				return answer
			}
			f.tickTo(tip.Block.Slot)

			f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

			require.NotEmpty(t, f.sentinel.requests)
			require.NotContains(t, f.graph.added, firstRoot)
			require.NotContains(t, f.graph.added, secondRoot)
			require.NotContains(t, f.graph.added, tipRoot)
		})
	}
}

// A peer may answer with fewer blocks than asked, so the lookup asks again above what it got.
func TestChainTipAncestorLookupContinuesAfterAPartialRangeResponse(t *testing.T) {
	f := newAncestorLookupFixture(t)
	first, firstRoot := f.child(f.parent, 65)
	second, secondRoot := f.child(first, 66)
	third, thirdRoot := f.child(second, 67)
	fourth, fourthRoot := f.child(third, 68)
	tip, tipRoot := f.child(fourth, 69)
	f.sentinel.serve = servingChain(3, first, second, third, fourth)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Equal(t, []ancestorRequest{
		{pid: ancestorPeer, start: 64, count: 5},
		{pid: ancestorPeer, start: 68, count: 1},
	}, f.sentinel.requests)
	for _, root := range []common.Hash{firstRoot, secondRoot, thirdRoot, fourthRoot, tipRoot} {
		require.Equal(t, 1, f.graph.added[root])
	}
}

// Each response is checked against the range of its own request, not against the window.
func TestChainTipAncestorLookupDropsAResponseBelowItsOwnRequest(t *testing.T) {
	f := newAncestorLookupFixture(t)
	first, _ := f.child(f.parent, 65)
	second, _ := f.child(first, 66)
	third, _ := f.child(second, 67)
	tip, tipRoot := f.child(third, 68)
	responses := [][]*cltypes.SignedBeaconBlock{{first}, {first, second}, {third}}
	f.sentinel.serve = func(call int, _, _ uint64) []*cltypes.SignedBeaconBlock { return responses[call] }
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, 2)
	require.NotContains(t, f.graph.added, tipRoot)
}

// The lookup links what it has before asking again, so a parent that is not at the slot below the
// orphan is found with one request.
func TestChainTipAncestorLookupLinksBeforeAskingAgain(t *testing.T) {
	f := newAncestorLookupFixture(t)
	middle, middleRoot := f.child(f.parent, 66)
	tip, tipRoot := f.child(middle, 71)
	f.sentinel.serve = servingChain(0, middle)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, 1)
	require.Equal(t, 1, f.graph.added[middleRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
}

func TestChainTipAncestorLookupStopsWhenAResponseEndsRightBelowTheOrphan(t *testing.T) {
	f := newAncestorLookupFixture(t)
	missing, _ := f.child(f.parent, 65)
	unrelated, unrelatedRoot := f.child(f.parent, 66)
	tip, tipRoot := f.child(missing, 67)
	f.sentinel.serve = servingChain(0, unrelated)
	f.tickTo(tip.Block.Slot)
	rejected := make(map[common.Hash]error)

	f.process(tip.Block.Slot, rejected, tip)

	require.Equal(t, []ancestorRequest{{pid: ancestorPeer, start: 64, count: 3}}, f.sentinel.requests)
	require.NotContains(t, f.graph.added, unrelatedRoot)
	require.NotContains(t, f.graph.added, tipRoot)
	require.Contains(t, rejected, tipRoot)
}

// A peer that keeps answering with one block that does not reach the orphan's parent costs
// at most four requests, the first of them for the whole 64 slot window.
func TestChainTipAncestorLookupCrossesAnEmptyPage(t *testing.T) {
	f := newAncestorLookupFixture(t)
	missing, _ := f.child(f.parent, 199)
	tip, tipRoot := f.child(missing, 200)
	f.sentinel.serve = func(_ int, start, count uint64) []*cltypes.SignedBeaconBlock {
		if start <= 199 && 199 < start+count {
			return []*cltypes.SignedBeaconBlock{missing}
		}
		return nil
	}
	f.tickTo(tip.Block.Slot)
	currentSlot := tip.Block.Slot
	f.pinCurrentSlot(&currentSlot)
	rejected := make(map[common.Hash]error)

	f.process(tip.Block.Slot, rejected, tip)

	require.NotContains(t, rejected, tipRoot)
	require.Contains(t, f.graph.added, tipRoot)
}

func TestChainTipAncestorLookupRejectsABlockPastThePage(t *testing.T) {
	f := newAncestorLookupFixture(t)
	missing, _ := f.child(f.parent, 199)
	tip, tipRoot := f.child(missing, 200)
	f.sentinel.serve = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock {
		return []*cltypes.SignedBeaconBlock{missing}
	}
	f.tickTo(tip.Block.Slot)
	currentSlot := tip.Block.Slot
	f.pinCurrentSlot(&currentSlot)
	rejected := make(map[common.Hash]error)

	f.process(tip.Block.Slot, rejected, tip)

	require.Len(t, f.sentinel.requests, 1, "a block outside the requested page fails the lookup")
	require.NotContains(t, f.graph.added, tipRoot)
}

func TestChainTipAncestorLookupRecoversShortAnswersAfterRequestCap(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint64
	}{{"above floor", 72}, {"at floor", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			floor := max(f.cfg.forkChoice.FinalizedCheckpoint().Epoch*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.forkChoice.AnchorSlot()) + 1
			start := floor + tc.offset
			slot := start + ancestorLookupWindow
			f.pinCurrentSlot(&slot)
			f.tickTo(slot)
			branch := f.linearBranch(max(start, f.parent.Block.Slot+1), slot-1, 1)
			tip, _ := f.child(branch[len(branch)-1], slot)
			f.sentinel.serve = servingChain(8, branch...)

			f.process(slot, make(map[common.Hash]error), tip)

			require.Len(t, f.sentinel.requests, 4)
			require.Equal(t, start, f.sentinel.requests[0].start)
			require.True(t, gapPartSelected(t, f.cfg))
			require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
			require.NotNil(t, f.cfg.chainTipGap)
			require.NotNil(t, f.cfg.chainTipGap.fork)
			require.Equal(t, rootOf(t, branch[0]), rootOf(t, f.cfg.chainTipGap.fork))
		})
	}
}

func TestChainTipAncestorLookupStopsAfterFourRequests(t *testing.T) {
	f := newAncestorLookupFixture(t)
	unknownParent, _ := f.child(f.parent, 150)
	tip, tipRoot := f.child(unknownParent, 200)
	f.sentinel.serve = func(_ int, start, _ uint64) []*cltypes.SignedBeaconBlock {
		block := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
		block.Block.Slot = start
		block.Block.ParentRoot = common.Hash{0xde, 0xad, byte(start)}
		return []*cltypes.SignedBeaconBlock{block}
	}
	f.tickTo(tip.Block.Slot)
	currentSlot := tip.Block.Slot
	f.pinCurrentSlot(&currentSlot)
	rejected := make(map[common.Hash]error)

	f.process(tip.Block.Slot, rejected, tip)

	require.Equal(t, []ancestorRequest{
		{pid: ancestorPeer, start: 136, count: maxChainTipRequestCount},
		{pid: ancestorPeer, start: 137, count: maxChainTipRequestCount},
		{pid: ancestorPeer, start: 138, count: maxChainTipRequestCount},
		{pid: ancestorPeer, start: 139, count: maxChainTipRequestCount},
	}, f.sentinel.requests)
	require.Contains(t, rejected, tipRoot)
	require.NotContains(t, f.graph.added, tipRoot)

	f.process(tip.Block.Slot, rejected, tip)
	require.Len(t, f.sentinel.requests, 4, "reaching the cap is a failed lookup")
}

// A parent that was rejected for its own fault is not fetched again; the child inherits the cause.
func TestChainTipAncestorLookupSkipsParentsRejectedInThisSync(t *testing.T) {
	f := newAncestorLookupFixture(t)
	middle, middleRoot := f.child(f.parent, 65)
	tip, tipRoot := f.child(middle, 66)
	f.sentinel.serve = servingChain(0, middle)
	f.tickTo(tip.Block.Slot)
	cause := errors.New("parent payload invalid")
	rejected := map[common.Hash]error{middleRoot: cause}

	f.process(tip.Block.Slot, rejected, tip)

	require.Empty(t, f.sentinel.requests)
	require.Equal(t, cause, rejected[tipRoot])
}

func TestChainTipSyncSkipsLookupForParentRejectedInAnEarlierBatch(t *testing.T) {
	f := newAncestorLookupFixture(t)
	f.tickTo(65)
	tooEarly, _ := f.child(f.parent, 66)
	child, _ := f.child(tooEarly, 67)
	reachesTarget, _ := f.child(f.parent, 65)
	f.sentinel.serve = servingChain(0, tooEarly)

	err := f.listen(reachesTarget.Block.Slot, []*cltypes.SignedBeaconBlock{tooEarly}, []*cltypes.SignedBeaconBlock{child}, []*cltypes.SignedBeaconBlock{reachesTarget})

	require.NoError(t, err)
	require.Empty(t, f.sentinel.requests)
}

// A parent that was only rejected for its own missing parent is the thing to look up.
func TestChainTipAncestorLookupFollowsAParentRejectedOnlyForItsOwnParent(t *testing.T) {
	f := newAncestorLookupFixture(t)
	middle, middleRoot := f.child(f.parent, 65)
	tip, tipRoot := f.child(middle, 66)
	f.sentinel.serve = servingChain(0, middle)
	f.tickTo(tip.Block.Slot)
	rejected := map[common.Hash]error{middleRoot: nil}

	f.process(tip.Block.Slot, rejected, tip)

	require.Len(t, f.sentinel.requests, 1)
	require.Equal(t, 1, f.graph.added[middleRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
}

// Every new orphan has another missing parent, so a fork deeper than the window would otherwise
// start a lookup on each poll.
func TestChainTipAncestorLookupWaitsASlotAfterAFailure(t *testing.T) {
	type serveFunc = func(int, uint64, uint64) []*cltypes.SignedBeaconBlock
	always := func(blocks ...*cltypes.SignedBeaconBlock) serveFunc {
		return func(int, uint64, uint64) []*cltypes.SignedBeaconBlock { return blocks }
	}
	for name, serve := range map[string]func(chain []*cltypes.SignedBeaconBlock) serveFunc{
		"an empty response": func([]*cltypes.SignedBeaconBlock) serveFunc { return servingChain(0) },
		"a transport error": func([]*cltypes.SignedBeaconBlock) serveFunc { return nil },
		"a chain that does not reach a known block": func(chain []*cltypes.SignedBeaconBlock) serveFunc {
			return servingChain(0, chain...)
		},
		"a response outside the requested range": func(chain []*cltypes.SignedBeaconBlock) serveFunc {
			return always(chain[0])
		},
		"a response with repeated slots": func(chain []*cltypes.SignedBeaconBlock) serveFunc {
			return always(chain[1], chain[1])
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			belowWindow, _ := f.child(f.parent, 100)
			missing, _ := f.child(belowWindow, 199)
			tip, tipRoot := f.child(missing, 200)
			f.sentinel.serve = serve([]*cltypes.SignedBeaconBlock{belowWindow, missing})
			currentSlot := tip.Block.Slot + 3
			f.tickTo(currentSlot)
			f.pinCurrentSlot(&currentSlot)

			f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
			failedRequests := len(f.sentinel.requests)
			rejected := make(map[common.Hash]error)
			f.process(tip.Block.Slot, rejected, tip)
			require.Len(t, f.sentinel.requests, failedRequests)
			require.Contains(t, rejected, tipRoot)

			currentSlot++
			f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
			require.Greater(t, len(f.sentinel.requests), failedRequests)
		})
	}
}

// The poll that delivers an orphan runs mid-slot, so a peer that stalls must not hold the caller
// beyond half a slot, however long the stage context lasts.
func TestChainTipAncestorLookupEndsWithinHalfASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		shortSlots := *f.cfg.beaconCfg
		shortSlots.SecondsPerSlot = 1
		f.cfg.beaconCfg = &shortSlots
		const (
			halfSlot     = time.Second / 2
			stageTimeout = 10 * time.Second
		)
		missing, _ := f.child(f.parent, 65)
		tip, _ := f.child(missing, 66)
		f.pinCurrentSlot(&tip.Block.Slot)
		var requestedAt, deadline time.Time
		var hasDeadline bool
		f.sentinel.onRequest = func(ctx context.Context) {
			requestedAt = time.Now()
			deadline, hasDeadline = ctx.Deadline()
			<-ctx.Done()
		}
		ctx, cancel := context.WithTimeout(t.Context(), stageTimeout)
		defer cancel()
		batch := &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: []*cltypes.SignedBeaconBlock{tip}, Peer: ancestorPeer}

		started := time.Now()
		blocks := withMissingAncestors(ctx, f.cfg, batch, make(map[common.Hash]error))

		require.Equal(t, []*cltypes.SignedBeaconBlock{tip}, blocks)
		require.Len(t, f.sentinel.requests, 1)
		require.False(t, requestedAt.IsZero())
		require.True(t, hasDeadline)
		require.LessOrEqual(t, deadline.Sub(requestedAt), halfSlot)
		require.Less(t, time.Since(started), stageTimeout/2, "a stalled lookup outlived its half-slot deadline")
		require.Equal(t, f.cfg.ethClock.GetCurrentSlot(), f.cfg.ancestorLookupFailedSlot)
	})
}

// A lookup that fails after the clock moved on throttles the slot it ended in.
func TestChainTipAncestorLookupThrottlesTheSlotItFailedIn(t *testing.T) {
	f := newAncestorLookupFixture(t)
	missing, _ := f.child(f.parent, 199)
	tip, _ := f.child(missing, 200)
	f.sentinel.serve = servingChain(0)
	f.tickTo(tip.Block.Slot)
	currentSlot := tip.Block.Slot + 3
	f.pinCurrentSlot(&currentSlot)
	f.sentinel.onRequest = func(context.Context) { currentSlot++ }

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
	failedRequests := len(f.sentinel.requests)
	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, failedRequests)
}

// Sending nothing is not a failed lookup, so it must not hold back the next orphan of the slot.
func TestChainTipAncestorLookupWithAnEmptyWindowDoesNotThrottleTheSlot(t *testing.T) {
	for name, slotAboveAnchor := range map[string]uint64{"at the anchor": 0, "right above the anchor": 1} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			belowFloor := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
			belowFloor.Block.Slot = f.cfg.forkChoice.AnchorSlot() + slotAboveAnchor
			belowFloor.Block.ParentRoot = common.Hash{0xde, 0xad}
			middle, middleRoot := f.child(f.parent, 65)
			tip, tipRoot := f.child(middle, 66)
			f.sentinel.serve = servingChain(0, middle)
			f.tickTo(tip.Block.Slot)
			currentSlot := tip.Block.Slot
			f.pinCurrentSlot(&currentSlot)

			f.process(belowFloor.Block.Slot, make(map[common.Hash]error), belowFloor)
			require.Empty(t, f.sentinel.requests)
			f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

			require.Len(t, f.sentinel.requests, 1)
			require.Equal(t, 1, f.graph.added[middleRoot])
			require.Equal(t, 1, f.graph.added[tipRoot])
		})
	}
}

// A fetched ancestor that its child builds on as FULL needs its envelope, which comes from a random
// peer as for any other batch.
func TestChainTipAncestorLookupFetchesTheEnvelopeOfAFullAncestor(t *testing.T) {
	f := newAncestorLookupFixtureWithoutParent(t)
	parentRoot, err := f.parent.Block.HashSSZ()
	require.NoError(t, err)
	fullChildRoot, err := f.fullChild.Block.HashSSZ()
	require.NoError(t, err)
	signTestBlock(t, f.graph.parentState, testProposerKey(t), f.fullChild)
	tip, tipRoot := f.child(f.fullChild, 66)
	f.sentinel.response = encodeEnvelopeResponse(t, f.cfg.beaconCfg, f.graph.envelopes[parentRoot])
	delete(f.graph.envelopes, parentRoot)
	f.sentinel.serve = servingChain(0, f.parent, f.fullChild)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Equal(t, []ancestorRequest{{pid: ancestorPeer, start: 64, count: 2}}, f.sentinel.requests)
	require.Equal(t, 1, f.sentinel.calls)
	for _, root := range []common.Hash{parentRoot, fullChildRoot, tipRoot} {
		require.Equal(t, 1, f.graph.added[root])
	}
}

func TestChainTipAncestorLookupDoesNotWaitAfterASuccess(t *testing.T) {
	f := newAncestorLookupFixture(t)
	firstMiddle, firstMiddleRoot := f.child(f.parent, 65)
	firstTip, firstTipRoot := f.child(firstMiddle, 66)
	secondMiddle, secondMiddleRoot := f.child(f.parent, 67)
	secondTip, secondTipRoot := f.child(secondMiddle, 68)
	f.sentinel.serve = servingChain(0, firstMiddle, secondMiddle)
	f.tickTo(secondTip.Block.Slot)
	currentSlot := secondTip.Block.Slot
	f.pinCurrentSlot(&currentSlot)

	f.process(firstTip.Block.Slot, make(map[common.Hash]error), firstTip)
	f.process(secondTip.Block.Slot, make(map[common.Hash]error), secondTip)

	require.Len(t, f.sentinel.requests, 2)
	for _, root := range []common.Hash{firstMiddleRoot, firstTipRoot, secondMiddleRoot, secondTipRoot} {
		require.Equal(t, 1, f.graph.added[root])
	}
}

func TestChainTipAncestorLookupDoesNotWaitAfterABatchWithoutAnOrphan(t *testing.T) {
	f := newAncestorLookupFixture(t)
	linked, linkedRoot := f.child(f.parent, 65)
	missing, missingRoot := f.child(f.parent, 66)
	tip, tipRoot := f.child(missing, 67)
	f.sentinel.serve = servingChain(0, missing)
	f.tickTo(tip.Block.Slot)
	currentSlot := tip.Block.Slot
	f.pinCurrentSlot(&currentSlot)

	f.process(linked.Block.Slot, make(map[common.Hash]error), linked)
	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, 1)
	for _, root := range []common.Hash{linkedRoot, missingRoot, tipRoot} {
		require.Equal(t, 1, f.graph.added[root])
	}
}

func TestChainTipAncestorLookupSkipsBatchesWithKnownParents(t *testing.T) {
	f := newAncestorLookupFixture(t)
	middle, middleRoot := f.child(f.parent, 65)
	tip, tipRoot := f.child(middle, 66)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), middle, tip)

	require.Empty(t, f.sentinel.requests)
	require.Equal(t, 1, f.graph.added[middleRoot])
	require.Equal(t, 1, f.graph.added[tipRoot])
}

func TestChainTipBatchStillReportsUnknownParentWhenThePeerHasNoAncestors(t *testing.T) {
	f := newAncestorLookupFixture(t)
	missing, _ := f.child(f.parent, 65)
	tip, tipRoot := f.child(missing, 66)
	f.sentinel.serve = servingChain(0)
	f.tickTo(tip.Block.Slot)
	f.cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
	f.cfg.chainTipRejections.lastLog = time.Now()
	rejected := make(map[common.Hash]error)

	f.process(tip.Block.Slot, rejected, tip)

	require.NotEmpty(t, f.sentinel.requests)
	require.Contains(t, rejected, tipRoot)
	reason := f.cfg.chainTipRejections.reasons["parent not in fork graph"]
	require.NotNil(t, reason)
	require.Equal(t, 1, reason.attempts)
}

func TestChainTipAncestorLookupNeedsAServingPeerAndAnRpcClient(t *testing.T) {
	for name, tamper := range map[string]func(*ancestorLookupFixture, *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]){
		"no serving peer": func(_ *ancestorLookupFixture, batch *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]) {
			batch.Peer = ""
		},
		"no rpc client": func(f *ancestorLookupFixture, _ *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]) { f.cfg.rpc = nil },
	} {
		t.Run(name, func(t *testing.T) {
			f := newAncestorLookupFixture(t)
			missing, _ := f.child(f.parent, 65)
			tip, _ := f.child(missing, 66)
			f.sentinel.serve = servingChain(0, missing)
			batch := &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: []*cltypes.SignedBeaconBlock{tip}, Peer: ancestorPeer}
			tamper(f, batch)

			blocks := withMissingAncestors(t.Context(), f.cfg, batch, make(map[common.Hash]error))

			require.Equal(t, []*cltypes.SignedBeaconBlock{tip}, blocks)
			require.Empty(t, f.sentinel.requests)
		})
	}
}

const pollPeer = "poll-peer"

// pollSentinel fails the first `failures` poll requests, then answers them from pollPeer.
type pollSentinel struct {
	*chainTipAncestorSentinel
	failures int
}

func (s *pollSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if s.failures > 0 {
		s.failures--
		return nil, errors.New("peer busy")
	}
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: pollPeer}}, nil
}

func TestChainTipPollBatchCarriesThePeerThatServedIt(t *testing.T) {
	for name, failures := range map[string]int{"first attempt": 0, "retry after a failed attempt": 1} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newAncestorLookupFixture(t)
				block, _ := f.child(f.parent, 65)
				digest, err := f.sentinel.clock.ComputeForkDigest(block.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
				require.NoError(t, err)
				var response bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
				sentinel := &pollSentinel{chainTipAncestorSentinel: f.sentinel, failures: failures}
				sentinel.response = response.Bytes()
				f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), sentinel, f.cfg.beaconCfg, f.sentinel.clock)

				batch, err := fetchBlocksFromReqResp(t.Context(), f.cfg, block.Block.Slot, 1)

				require.NoError(t, err)
				require.Len(t, batch.Data, 1)
				require.Equal(t, pollPeer, batch.Peer)
			})
		})
	}
}

func TestPendingSafeUpdateFetchesMissedParent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		middle, middleRoot := f.child(f.parent, 65)
		tip, tipRoot := f.child(middle, 66)
		f.tickTo(tip.Block.Slot)
		f.pinCurrentSlot(&tip.Block.Slot)
		f.cfg.emitter = beaconevents.NewEventEmitter()
		f.cfg.safeUpdatePending = true
		digest, err := f.sentinel.clock.ComputeForkDigest(tip.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
		require.NoError(t, err)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, middle, digest[:]...))
		require.NoError(t, response.WriteByte(0))
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, tip, digest[:]...))
		f.sentinel.response = response.Bytes()
		f.sentinel.SentinelClient = &statusSentinel{}
		f.sentinel.chainTipBatchEnvelopeSentinel.onRequest = func(ctx context.Context) error {
			return common.Sleep(ctx, 2500*time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()

		args := Args{seenSlot: f.parent.Block.Slot, targetSlot: middle.Block.Slot}
		stage := ConsensusClStages().Stages[ChainTipSync]
		engine := f.cfg.executionClient.(*testExecutionEngine)
		for _, deferred := range []error{execution_client.ErrForkChoiceUpdateBusy, execution_client.ErrForkChoiceUpdateSyncing} {
			start := time.Now()
			require.NoError(t, stage.ActionFunc(ctx, log.Root(), f.cfg, args))
			require.GreaterOrEqual(t, time.Since(start), time.Second)
			require.Less(t, time.Since(start), 1500*time.Millisecond)
			require.Equal(t, ForkChoice, stage.TransitionFunc(f.cfg, args, nil))
			head, slot, err := f.cfg.forkChoice.GetHeadNode()
			require.NoError(t, err)
			engine.forkChoiceErr = deferred
			require.NoError(t, notifyServicesOfHeadErr(ctx, log.Root(), f.cfg, head, slot))
			args.targetSlot = tip.Block.Slot
			require.True(t, f.cfg.safeUpdatePending)
			require.Zero(t, f.graph.added[tipRoot])
		}
		require.Len(t, engine.forkChoiceHeads, 2)
		err = stage.ActionFunc(ctx, log.Root(), f.cfg, args)

		require.NoError(t, err)
		require.Equal(t, 1, f.sentinel.calls)
		require.Equal(t, 1, f.graph.added[middleRoot], "fetch the parent missed by gossip")
		require.Equal(t, 1, f.graph.added[tipRoot], "import its child after recovery")
		head, _, err := f.cfg.forkChoice.GetHead(nil)
		require.NoError(t, err)
		require.Equal(t, tipRoot, head)
		require.True(t, f.cfg.safeUpdatePending)
	})
}

func TestPendingChainTipFetchFollowsNewTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		seen := f.parent.Block.Slot
		tip, tipRoot := f.child(f.parent, seen+1)
		f.tickTo(tip.Block.Slot)
		f.pinCurrentSlot(&tip.Block.Slot)
		f.cfg.emitter = beaconevents.NewEventEmitter()
		digest, err := f.sentinel.clock.ComputeForkDigest(tip.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
		require.NoError(t, err)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, tip, digest[:]...))
		f.sentinel.response = response.Bytes()
		f.cfg.safeUpdatePending = true
		f.cfg.pendingTipFetch = startChainTipFetch(t.Context(), f.cfg, Args{targetSlot: seen})
		synctest.Wait()

		f.cfg.safeUpdatePending = false
		require.NoError(t, chainTipSync(t.Context(), log.Root(), f.cfg, Args{seenSlot: seen, targetSlot: tip.Block.Slot}))
		require.Equal(t, 1, f.graph.added[tipRoot], "the same stage pass must fetch the new target")
	})
}

func TestPendingSafeUpdateBoundsMissedBlockWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		targetSlot := f.parent.Block.Slot + 1
		f.pinCurrentSlot(&targetSlot)
		f.cfg.emitter = beaconevents.NewEventEmitter()
		f.cfg.safeUpdatePending = true
		f.cfg.forkChoice.EnableFastConfirmation(f.cfg.forkChoice.FinalizedCheckpoint())
		now := (targetSlot+1)*f.cfg.beaconCfg.SecondsPerSlot*1000 - 1
		f.cfg.forkChoice.OnTick(now)
		require.NoError(t, f.cfg.forkChoice.OnFastConfirmation(t.Context(), now, nil))
		require.Len(t, f.cfg.forkChoice.FastConfirmationChanged(), 1)
		started := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()

		err := chainTipSync(ctx, log.Root(), f.cfg, Args{seenSlot: f.parent.Block.Slot, targetSlot: targetSlot})

		require.NoError(t, err)
		synctest.Wait()
		require.Positive(t, f.sentinel.calls, "try fetching even while a safe update is pending")
		require.LessOrEqual(t, time.Since(started), 2*time.Second, "retry publication even if no block arrives")
		require.True(t, f.cfg.safeUpdatePending)
		require.Empty(t, f.cfg.forkChoice.FastConfirmationChanged())

		stopped, stop := context.WithCancel(t.Context())
		stop()
		require.ErrorIs(t, chainTipSync(stopped, log.Root(), f.cfg, Args{seenSlot: f.parent.Block.Slot, targetSlot: targetSlot}), context.Canceled)
	})
}

func TestChainTipSyncSlowImportWhileSafeUpdatePending(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pending bool
		cancel  bool
		delay   time.Duration
		timeout bool
	}{
		{"pending", true, false, 2 * time.Second, false},
		{"flag off", false, false, 2 * time.Second, false},
		{"stage canceled", true, true, 2 * time.Second, false},
		{"pending import timeout", true, false, 30 * time.Second, true},
		{"flag off import timeout", false, false, 30 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newAncestorLookupFixture(t)
				block, root := f.child(f.parent, 65)
				f.tickTo(block.Block.Slot)
				f.pinCurrentSlot(&block.Block.Slot)
				f.cfg.emitter = beaconevents.NewEventEmitter()
				f.cfg.safeUpdatePending = tc.pending
				digest, err := f.sentinel.clock.ComputeForkDigest(block.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
				require.NoError(t, err)
				var response bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
				f.sentinel.response = response.Bytes()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				f.cfg.indiciesDB = &blockWriteErrorDB{RwDB: f.cfg.indiciesDB, beforeUpdate: func(importCtx context.Context) error {
					if tc.cancel {
						cancel()
					}
					return common.Sleep(importCtx, tc.delay)
				}}

				started := time.Now()
				err = chainTipSync(ctx, log.Root(), f.cfg, Args{seenSlot: f.parent.Block.Slot, targetSlot: block.Block.Slot})

				if tc.cancel {
					require.ErrorIs(t, err, context.Canceled)
					require.NotNil(t, f.cfg.pendingBlockWrite)
					return
				}
				if tc.timeout {
					if tc.pending {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, context.DeadlineExceeded)
					}
					require.NotNil(t, f.cfg.pendingBlockWrite)
					require.InDelta(t, 25, time.Since(started).Seconds(), 0.1)
					return
				}
				require.NoError(t, err)
				require.Nil(t, f.cfg.pendingBlockWrite, "fetch timeout must not cancel block persistence")
				require.Equal(t, 1, f.graph.added[root])
				require.NoError(t, f.cfg.indiciesDB.View(t.Context(), func(tx kv.Tx) error {
					slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
					require.NoError(t, err)
					require.NotNil(t, slot)
					require.Equal(t, block.Block.Slot, *slot)
					return nil
				}))
				require.Equal(t, tc.pending, f.cfg.safeUpdatePending)
			})
		})
	}
}

func TestChainTipBatchSlowPayloadImportOutlivesFetchDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
		cfg.rpc, _ = newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, graph.envelopes[parentRoot])
		delete(graph.envelopes, parentRoot)
		const fetchDeadline = time.Second
		engine.newPayloadFn = validatedAfterFetchDeadline(fetchDeadline)
		fetchCtx, cancel := context.WithTimeout(t.Context(), fetchDeadline)
		defer cancel()
		rejected := make(map[common.Hash]error)

		reached := processChainTipBatch(t.Context(), fetchCtx, cfg, Args{targetSlot: child.Block.Slot}, []*cltypes.SignedBeaconBlock{child}, make(map[common.Hash]struct{}), rejected)

		require.True(t, reached)
		require.Empty(t, rejected)
		require.ErrorIs(t, fetchCtx.Err(), context.DeadlineExceeded)
		require.Equal(t, 1, engine.newPayloadCalls)
		require.True(t, cfg.forkChoice.IsPayloadVerified(parentRoot))
	})
}

func TestChainTipAncestorLookupOuterDeadlineDoesNotThrottleSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		missing, _ := f.child(f.parent, 65)
		tip, _ := f.child(missing, 66)
		f.tickTo(tip.Block.Slot)
		f.pinCurrentSlot(&tip.Block.Slot)
		f.cfg.emitter = beaconevents.NewEventEmitter()
		f.cfg.safeUpdatePending = true
		batch := &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: []*cltypes.SignedBeaconBlock{tip}, Peer: ancestorPeer}
		f.sentinel.onRequest = func(ctx context.Context) { <-ctx.Done() }
		importCtx, cancelImport := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancelImport()
		fetchCtx, cancelFetch := context.WithTimeout(importCtx, time.Second)
		defer cancelFetch()
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1)
		respCh <- batch
		started := time.Now()
		err := listenToIncomingBlocksUntilANewBlockIsReceived(importCtx, fetchCtx, log.Root(), f.cfg, Args{targetSlot: tip.Block.Slot}, respCh, make(chan error))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, importCtx.Err())
		require.InDelta(t, 1, time.Since(started).Seconds(), 0.1)
		require.Len(t, f.sentinel.requests, 1)
		require.Zero(t, f.cfg.ancestorLookupFailedSlot)

		f.sentinel.onRequest = nil
		f.sentinel.serve = servingChain(0, missing)
		blocks := withMissingAncestors(importCtx, f.cfg, batch, make(map[common.Hash]error))
		require.Len(t, f.sentinel.requests, 2, "retry in the same slot once the outer deadline is gone")
		require.Len(t, blocks, 2)
		require.Equal(t, missing.Block.Slot, blocks[0].Block.Slot)
	})
}

func TestChainTipAncestorLookupOuterDeadlineThrottlesWithoutFCR(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		missing, _ := f.child(f.parent, 65)
		tip, _ := f.child(missing, 66)
		f.pinCurrentSlot(&tip.Block.Slot)
		f.sentinel.onRequest = func(ctx context.Context) { <-ctx.Done() }
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		batch := &peers.PeeredObject[[]*cltypes.SignedBeaconBlock]{Data: []*cltypes.SignedBeaconBlock{tip}, Peer: ancestorPeer}

		require.Equal(t, batch.Data, withMissingAncestors(ctx, f.cfg, batch, nil))
		require.Equal(t, tip.Block.Slot, f.cfg.ancestorLookupFailedSlot)
		require.Equal(t, batch.Data, withMissingAncestors(t.Context(), f.cfg, batch, nil))
		require.Len(t, f.sentinel.requests, 1)
	})
}

func TestChainTipSlowEnvelopesUseFetchDeadline(t *testing.T) {
	for _, kind := range []string{"parent", "anchor"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg, graph, parentRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
				peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, graph.envelopes[parentRoot])
				cfg.rpc = peerRPC
				sentinel.onRequest = stallEnvelopeRequest
				delete(graph.envelopes, parentRoot)
				if kind == "anchor" {
					cfg.forkChoice = newAnchorForkChoiceStore(t, cfg.beaconCfg, graph.parentState, engine)
					child.Block.ParentRoot = cfg.forkChoice.AnchorRoot()
					cfg.caplinConfig.DisabledCheckpointSync = true
					signTestBlock(t, graph.parentState, testProposerKey(t), child)
				}
				importCtx, cancelImport := context.WithTimeout(t.Context(), 25*time.Second)
				defer cancelImport()
				fetchCtx, cancelFetch := context.WithTimeout(importCtx, time.Second)
				defer cancelFetch()
				started := time.Now()
				rejected := make(map[common.Hash]error)
				require.False(t, processChainTipBatch(importCtx, fetchCtx, cfg, Args{targetSlot: child.Block.Slot}, []*cltypes.SignedBeaconBlock{child}, make(map[common.Hash]struct{}), rejected))
				require.Positive(t, sentinel.calls)
				require.NotEmpty(t, rejected)
				require.NoError(t, importCtx.Err())
				require.ErrorIs(t, fetchCtx.Err(), context.DeadlineExceeded)
				require.InDelta(t, 1, time.Since(started).Seconds(), 0.1)
			})
		})
	}
}

func (*chainTipBatchEnvelopeSentinel) RewardPeer(context.Context, *sentinelproto.Peer, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

// gapBelowTheLookupWindow returns an orphan whose parent links to the node's chain only through a block older
// than the ancestor lookup window, and makes the peer serve that chain. It also returns the orphan's ancestors.
func (f *ancestorLookupFixture) gapBelowTheLookupWindow() (*cltypes.SignedBeaconBlock, []*cltypes.SignedBeaconBlock) {
	older, _ := f.child(f.parent, f.parent.Block.Slot+1)
	inWindow, _ := f.child(older, older.Block.Slot+ancestorLookupWindow)
	tip, _ := f.child(inWindow, inWindow.Block.Slot+1)
	f.sentinel.serve = servingChain(0, older, inWindow)
	return tip, []*cltypes.SignedBeaconBlock{older, inWindow}
}

// gapPartSelected reports whether ForkChoice, for a node at its target slot, selects a ForwardSync part for a gap.
func gapPartSelected(t *testing.T, cfg *Cfg) bool {
	t.Helper()
	selected := ConsensusClStages().Stages[ForkChoice].TransitionFunc(cfg, Args{hasDownloaded: true}, nil) == ForwardSync
	require.Equal(t, selected, cfg.chainTipGapPartPending)
	cfg.chainTipGapPartPending = false
	return selected
}

// A parent older than the lookup window is out of chain-tip reach, so the stage records a gap, and ForkChoice selects
// ForwardSync parts for it until the gap ends.
func TestChainTipAncestorLookupRecordsAGapBelowTheWindow(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Equal(t, tip.Block.Slot, f.cfg.chainTipGap.slot)
	require.Equal(t, ancestorPeer, f.cfg.chainTipGap.peer)
	require.Equal(t, ForkChoice, ConsensusClStages().Stages[ChainTipSync].TransitionFunc(f.cfg, Args{}, nil))
	require.True(t, gapPartSelected(t, f.cfg))
	endChainTipGap(f.cfg, false)
	require.False(t, gapPartSelected(t, f.cfg))
}

// An empty answer for the rest of the window does not link the orphan either.
func TestChainTipAncestorLookupRecordsAGapOnAnEmptyWindow(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	f.sentinel.serve = servingChain(0)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.NotEmpty(t, f.sentinel.requests)
	require.NotNil(t, f.cfg.chainTipGap)
}

// When the window already reaches the lowest slot fork choice admits, ForwardSync could not reach further.
func TestChainTipAncestorLookupRecordsNoGapWhenTheWindowReachesTheFloor(t *testing.T) {
	f := newAncestorLookupFixture(t)
	inWindow, _ := f.child(f.parent, f.parent.Block.Slot+2)
	inWindow.Block.ParentRoot = common.Hash{0xde, 0xad}
	tip, _ := f.child(inWindow, inWindow.Block.Slot+1)
	f.sentinel.serve = servingChain(0, inWindow)
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, 1)
	require.Nil(t, f.cfg.chainTipGap)
}

// A peer that does not answer says nothing about where the parent is.
func TestChainTipAncestorLookupRecordsNoGapWhenThePeerFails(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	f.sentinel.serve = nil
	f.tickTo(tip.Block.Slot)

	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

	require.Len(t, f.sentinel.requests, 1)
	require.Nil(t, f.cfg.chainTipGap)
}

func TestChainTipAncestorLookupBacksOffAfterAGap(t *testing.T) {
	for _, tc := range []struct {
		linked bool
		epochs uint64
	}{{linked: true, epochs: 1}, {linked: false, epochs: 4}} {
		f := newAncestorLookupFixture(t)
		tip, _ := f.gapBelowTheLookupWindow()
		slot := tip.Block.Slot
		f.pinCurrentSlot(&slot)
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
		gap := f.cfg.chainTipGap
		require.NotNil(t, gap)
		slot++
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
		require.Same(t, gap, f.cfg.chainTipGap, "an open gap is kept")

		endChainTipGap(f.cfg, !tc.linked)
		slot += tc.epochs*f.cfg.beaconCfg.SlotsPerEpoch - 1
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
		require.Nil(t, f.cfg.chainTipGap, "linked %v: a new gap before the back-off ends", tc.linked)

		slot++
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
		require.NotNil(t, f.cfg.chainTipGap, "linked %v", tc.linked)
	}
}

func TestChainTipGapBackoffIsPerPeer(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	start, slotsPerEpoch := tip.Block.Slot, f.cfg.beaconCfg.SlotsPerEpoch
	slot := start
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)

	recordChainTipGap(f.cfg, "first", tip, start-ancestorLookupWindow)
	require.NotNil(t, f.cfg.chainTipGap)
	endChainTipGap(f.cfg, true)

	slot = start + slotsPerEpoch - 1
	f.process(slot, make(map[common.Hash]error), tip)
	require.Nil(t, f.cfg.chainTipGap, "all peers wait one epoch")

	slot++
	f.process(slot, make(map[common.Hash]error), tip)
	require.NotNil(t, f.cfg.chainTipGap, "a different peer can start recovery after one epoch")
	require.Equal(t, ancestorPeer, f.cfg.chainTipGap.peer)
	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
	require.NotNil(t, f.cfg.chainTipGap)
	require.NotNil(t, f.cfg.chainTipGap.fork)
	endChainTipGap(f.cfg, true)

	slot = start + 4*slotsPerEpoch - 1
	recordChainTipGap(f.cfg, "first", tip, start-ancestorLookupWindow)
	require.Nil(t, f.cfg.chainTipGap, "a second failure must preserve the first peer's deadline")
	slot++
	recordChainTipGap(f.cfg, ancestorPeer, tip, start-ancestorLookupWindow)
	require.Nil(t, f.cfg.chainTipGap, "the second peer's deadline is one epoch later")
	recordChainTipGap(f.cfg, "first", tip, start-ancestorLookupWindow)
	require.NotNil(t, f.cfg.chainTipGap)
	endChainTipGap(f.cfg, false)
	require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, "first")
	require.Contains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)

	slot += slotsPerEpoch
	f.process(slot, make(map[common.Hash]error), tip)
	require.NotNil(t, f.cfg.chainTipGap)
}

func TestChainTipGapBackoffBoundsPeerRotation(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)

	for i, peer := range []string{"a", "b", "c", "d", "e"} {
		recordChainTipGap(f.cfg, peer, tip, tip.Block.Slot-ancestorLookupWindow)
		require.NotNil(t, f.cfg.chainTipGap)
		if i == 1 {
			slot-- // The local clock moves back during recovery.
		}
		endChainTipGap(f.cfg, true)
		require.Len(t, f.cfg.chainTipGapPeerRetrySlot, min(i+1, 4))
		slot = f.cfg.chainTipGapRetrySlot
	}
}

// ChainTipSync can change the head or the execution head without a new head root, so with a gap open it always goes to
// ForkChoice, which then selects the gap part, also when the node is behind its target slot.
func TestChainTipGapPartRunsAfterForkChoice(t *testing.T) {
	chainTipTransition := ConsensusClStages().Stages[ChainTipSync].TransitionFunc
	forkChoiceTransition := ConsensusClStages().Stages[ForkChoice].TransitionFunc
	for _, behind := range []uint64{1, 0} {
		for _, headUnpublished := range []bool{true, false} {
			for _, safeUpdatePending := range []bool{true, false} {
				f := newAncestorLookupFixture(t)
				tip, _ := f.gapBelowTheLookupWindow()
				f.tickTo(tip.Block.Slot)
				f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
				f.cfg.safeUpdatePending = safeUpdatePending
				args := Args{peers: 1, hasDownloaded: true, seenSlot: tip.Block.Slot - behind, targetSlot: tip.Block.Slot, headUnpublished: headUnpublished}
				name := fmt.Sprintf("behind %d, head unpublished %v, safe update pending %v", behind, headUnpublished, safeUpdatePending)

				require.Equal(t, ForkChoice, chainTipTransition(f.cfg, args, nil), name)

				args.headUnpublished = false
				if safeUpdatePending {
					require.NotEqual(t, ForwardSync, forkChoiceTransition(f.cfg, args, nil), "%s: the safe update is retried first", name)
					require.False(t, f.cfg.chainTipGapPartPending, name)
					f.cfg.safeUpdatePending = false
				}
				require.Equal(t, ForwardSync, forkChoiceTransition(f.cfg, args, nil), name)
				require.True(t, f.cfg.chainTipGapPartPending, name)
			}
		}
	}
}

func TestChainTipGapRepublishesChangedHead(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	f.tickTo(tip.Block.Slot)
	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
	require.NotNil(t, f.cfg.chainTipGap)
	transition := ConsensusClStages().Stages[ForkChoice].TransitionFunc
	args := Args{hasDownloaded: true, peers: 1, seenSlot: tip.Block.Slot, targetSlot: tip.Block.Slot, headUnpublished: true}
	require.Equal(t, ForkChoice, transition(f.cfg, args, nil))
	require.False(t, f.cfg.chainTipGapPartPending)
	require.Equal(t, ForwardSync, transition(f.cfg, args, nil), "a moving head cannot starve recovery")
	require.True(t, f.cfg.chainTipGapPartPending)

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, args))
	require.NotNil(t, f.cfg.chainTipGap.fork)
	require.Equal(t, ForkChoice, transition(f.cfg, args, nil), "the next part gets its own publication retry")
	args.headUnpublished = false
	require.Equal(t, ForwardSync, transition(f.cfg, args, nil))
}

// A node an epoch behind would run an ordinary ForwardSync, which starts maxReorgRange slots below the highest seen
// slot and cannot reach a deeper fork point, so the run is a gap part, whichever stage goes to ForwardSync.
func TestChainTipGapPartReplacesAnEpochLagForwardSync(t *testing.T) {
	args := Args{peers: 1, hasDownloaded: true, seenEpoch: 1, targetEpoch: 3, seenSlot: 32, targetSlot: 96}
	for _, stage := range []StageName{ForkChoice, CleanupAndPruning} {
		f := newAncestorLookupFixture(t)
		tip, ancestors := f.gapBelowTheLookupWindow()
		slot := tip.Block.Slot
		f.pinCurrentSlot(&slot)
		f.tickTo(slot)
		f.process(slot, make(map[common.Hash]error), tip)
		f.cfg.safeUpdatePending = true
		require.Equal(t, ForwardSync, ConsensusClStages().Stages[stage].TransitionFunc(f.cfg, args, nil), stage)
		f.sentinel.serve = servingChain(0, ancestors[0])

		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, args))

		require.Nil(t, f.cfg.chainTipGap, "%s: the part's fork point search ends the gap of another branch", stage)
	}
}

func TestChainTipGapPartWaitsAfterAFailedForkChoice(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	f.tickTo(tip.Block.Slot)
	f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
	args := Args{peers: 1, hasDownloaded: true, seenSlot: tip.Block.Slot, targetSlot: tip.Block.Slot}

	require.NotEqual(t, ForwardSync, ConsensusClStages().Stages[ForkChoice].TransitionFunc(f.cfg, args, errors.New("no head")))
	require.False(t, f.cfg.chainTipGapPartPending)
	require.True(t, chainTipGapOpen(f.cfg))
}

// Gossip can link the gap while a fork point request waits, so an answer from another branch does not end it as unlinked.
func TestForwardSyncEndsAGapLinkedDuringAForkPointRequest(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)
	f.process(slot, make(map[common.Hash]error), tip)
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)
	parentRoot, err := f.parent.Block.HashSSZ()
	require.NoError(t, err)
	other, _ := f.child(f.parent, gap.low-1)
	f.sentinel.serve = servingChain(0, other)
	f.sentinel.onRequest = func(context.Context) { gap.parent = parentRoot }
	require.True(t, gapPartSelected(t, f.cfg))

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

	require.Nil(t, f.cfg.chainTipGap)
	require.Equal(t, slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot, "a linked gap gets the short back-off")
}

func TestForwardSyncKeepsAGapWhoseSearchFailsAfterProgress(t *testing.T) {
	f := newAncestorLookupFixture(t)
	const tipSlot = 301
	slot := uint64(tipSlot)
	f.pinCurrentSlot(&slot)
	f.tickTo(tipSlot)
	branch := f.linearBranch(f.parent.Block.Slot+100, tipSlot-1, f.cfg.beaconCfg.SlotsPerEpoch)
	tip, _ := f.child(branch[len(branch)-1], tipSlot)
	recordChainTipGap(f.cfg, ancestorPeer, tip, tipSlot-ancestorLookupWindow)
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)
	f.sentinel.serve = func(call int, start, count uint64) []*cltypes.SignedBeaconBlock {
		if call > 0 {
			return nil
		}
		return servingChain(1, branch...)(call, start, count)
	}
	f.sentinel.onRequest = func(context.Context) {
		if len(f.sentinel.requests) > 1 {
			f.sentinel.serve = nil // the peer is busy
		}
	}
	require.True(t, gapPartSelected(t, f.cfg))

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

	require.Same(t, gap, f.cfg.chainTipGap, "the search moved, so a failed request keeps the gap")
	require.NotZero(t, gap.rest)
	require.NotEmpty(t, gap.page)
}

// A gap ends once fork choice links it by other means, or once its block's slot is finalized.
func TestChainTipGapEndsWhenLinkedOrFinalized(t *testing.T) {
	t.Run("parent imported", func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		tip, ancestors := f.gapBelowTheLookupWindow()
		f.tickTo(tip.Block.Slot)
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)

		f.process(tip.Block.Slot, make(map[common.Hash]error), ancestors...)
		require.False(t, chainTipGapOpen(f.cfg))
		require.Nil(t, f.cfg.chainTipGap)
		require.Equal(t, f.cfg.ethClock.GetCurrentSlot()+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
	})
	t.Run("slot finalized", func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		tip, _ := f.gapBelowTheLookupWindow()
		f.tickTo(tip.Block.Slot)
		f.process(tip.Block.Slot, make(map[common.Hash]error), tip)
		require.True(t, chainTipGapOpen(f.cfg))

		f.cfg.chainTipGap.slot = f.cfg.forkChoice.FinalizedCheckpoint().Epoch * f.cfg.beaconCfg.SlotsPerEpoch
		require.False(t, chainTipGapOpen(f.cfg))
		require.Nil(t, f.cfg.chainTipGap)
		require.Equal(t, f.cfg.ethClock.GetCurrentSlot()+chainTipGapUnlinkedBackoffEpochs*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
	})
}

// A part selected for a gap that ended before the part started does nothing.
func TestForwardSyncSkipsAPartForAClosedGap(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, ancestors := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)
	f.process(slot, make(map[common.Hash]error), tip)
	require.Equal(t, ForwardSync, ConsensusClStages().Stages[ForkChoice].TransitionFunc(f.cfg, Args{hasDownloaded: true}, nil))
	f.process(slot, make(map[common.Hash]error), ancestors...)
	requests := len(f.sentinel.requests)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, forwardSync(ctx, log.Root(), f.cfg, Args{}))

	require.Len(t, f.sentinel.requests, requests)
	require.False(t, f.cfg.chainTipGapPartPending)
	require.Nil(t, f.cfg.chainTipGap)
}

// A part that passes the gap's block without linking it downloaded another branch, so the gap ends without a link.
func TestChainTipGapEndsWhenAPartPassesItsBlock(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)
	f.process(slot, make(map[common.Hash]error), tip)
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)

	finishChainTipGapPart(f.cfg, gap, f.parent.Block.Slot, gap.slot, true, false)

	require.Nil(t, f.cfg.chainTipGap)
	require.Equal(t, slot+chainTipGapUnlinkedBackoffEpochs*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
}

// The fork point search follows the gap's branch by parent root, so a peer that serves another branch below the gap's
// block ends the gap without a download.
func TestForwardSyncEndsAGapWhosePeerServesAnotherBranch(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, ancestors := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)
	f.process(slot, make(map[common.Hash]error), tip)
	require.True(t, gapPartSelected(t, f.cfg))
	f.sentinel.serve = servingChain(0, ancestors[0])

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

	require.Nil(t, f.cfg.chainTipGap)
	require.Equal(t, slot+chainTipGapUnlinkedBackoffEpochs*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
	_, imported := f.cfg.forkChoice.GetHeader(ancestors[0].Block.ParentRoot)
	require.True(t, imported)
	root, err := ancestors[0].Block.HashSSZ()
	require.NoError(t, err)
	_, imported = f.cfg.forkChoice.GetHeader(root)
	require.False(t, imported, "no part downloads the other branch")
}

// forwardSyncAncestorSentinel also serves forward sync, which sends range requests without a chosen peer, from the
// serving peer.
type forwardSyncAncestorSentinel struct {
	*chainTipAncestorSentinel
	statusMu *sync.Mutex
	statuses *[]*sentinelproto.Status
}

func (s forwardSyncAncestorSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	if !strings.Contains(req.Topic, communication.BeaconBlocksByRangeTopic) {
		return s.chainTipAncestorSentinel.SendRequest(ctx, req, opts...)
	}
	return s.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{Data: req.Data, Topic: req.Topic, Pid: ancestorPeer}, opts...)
}

func (s forwardSyncAncestorSentinel) SetStatus(_ context.Context, status *sentinelproto.Status, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.statusMu.Lock()
	defer s.statusMu.Unlock()
	*s.statuses = append(*s.statuses, status)
	return &sentinelproto.EmptyMessage{}, nil
}

// writeIndices stores the block indices that ForkChoice reads, for blocks that the test imports without processBlock.
func (f *ancestorLookupFixture) writeIndices(blocks ...*cltypes.SignedBeaconBlock) {
	f.t.Helper()
	require.NoError(f.t, f.cfg.indiciesDB.Update(f.t.Context(), func(tx kv.RwTx) error {
		for _, block := range blocks {
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false); err != nil {
				return err
			}
		}
		return nil
	}))
}

// The other branch forks more than maxReorgRange slots below the highest seen slot, after more skipped slots than a
// range request covers.
func TestForwardSyncRecoversAChainTipGapBelowTheReorgRange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		var statusMu sync.Mutex
		var statuses []*sentinelproto.Status
		f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), forwardSyncAncestorSentinel{f.sentinel, &statusMu, &statuses}, f.cfg.beaconCfg, f.sentinel.clock)
		f.cfg.syncedData = synced_data.NewSyncedDataManager(f.cfg.beaconCfg, true)
		f.cfg.blobDownloader = &network2.BlobHistoryDownloader{}
		f.cfg.attestationDataProducer = noOpAttestationDataProducer{}
		f.cfg.dirs = datadir.New(t.TempDir())
		const tipSlot = 501
		clock := &steppedClock{EthereumClock: f.cfg.ethClock, slotsPerEpoch: f.cfg.beaconCfg.SlotsPerEpoch}
		clock.slot.Store(tipSlot)
		f.cfg.ethClock = clock
		f.tickTo(tipSlot)
		own, ownRoot := f.child(f.parent, tipSlot-1)
		require.NoError(t, f.cfg.forkChoice.OnBlock(t.Context(), own, false, false, false))
		require.EqualValues(t, tipSlot-1, f.cfg.forkChoice.HighestSeen())

		branch := f.linearBranch(f.parent.Block.Slot+100, tipSlot, f.cfg.beaconCfg.SlotsPerEpoch)
		slots := map[common.Hash]uint64{ownRoot: own.Block.Slot}
		for _, block := range branch {
			slots[rootOf(t, block)] = block.Block.Slot
		}
		fork, tip := branch[0], branch[len(branch)-1]
		require.Less(t, fork.Block.Slot+maxReorgRange, f.cfg.forkChoice.HighestSeen(), "the fork point is below the reorg range")
		f.sentinel.serve = servingChain(0, branch...)
		f.process(tipSlot, make(map[common.Hash]error), tip)
		require.NotNil(t, f.cfg.chainTipGap)
		f.writeIndices(f.parent, own)

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		var moved atomic.Bool
		f.sentinel.onRequest = func(context.Context) {
			if moved.CompareAndSwap(false, true) {
				clock.slot.Add(2)
			}
		}
		var downloadStatuses []*sentinelproto.Status
		parts := 0
		for ; f.cfg.chainTipGap != nil; parts++ {
			require.Less(t, parts, 3)
			require.NoError(t, doForkchoiceRoutine(ctx, log.Root(), f.cfg, Args{}))
			require.Equal(t, ForwardSync, ConsensusClStages().Stages[ForkChoice].TransitionFunc(f.cfg, Args{hasDownloaded: true}, nil))
			requests := len(f.sentinel.requests)
			moved.Store(false)
			statusMu.Lock()
			statuses = nil
			statusMu.Unlock()
			require.NoError(t, forwardSync(ctx, log.Root(), f.cfg, Args{}))
			if parts == 1 {
				require.Equal(t, fork.Block.Slot, f.sentinel.requests[requests].start, "the first range starts at the fork block")
				statusMu.Lock()
				downloadStatuses = slices.Clone(statuses)
				statusMu.Unlock()
			}
			if f.cfg.chainTipGap != nil {
				require.Equal(t, ForkChoice, ConsensusClStages().Stages[ForwardSync].TransitionFunc(f.cfg, Args{}, nil))
			}
		}
		require.Equal(t, 2, parts)
		require.NoError(t, doForkchoiceRoutine(ctx, log.Root(), f.cfg, Args{}))

		for _, block := range branch {
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			_, known := f.cfg.forkChoice.GetHeader(root)
			require.True(t, known, "slot %d", block.Block.Slot)
		}
		tipRoot, err := tip.Block.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(tipRoot), f.cfg.committedRoot, "ForkChoice publishes the imported branch")
		require.EqualValues(t, tipSlot+4, clock.slot.Load(), "the clock moves during each part")
		require.Equal(t, clock.slot.Load()+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)

		require.NotEmpty(t, downloadStatuses, "the download updates the status")
		for _, status := range downloadStatuses {
			slot, ok := slots[gointerfaces.ConvertH256ToHash(status.HeadRoot)]
			require.True(t, ok, "the head root is a known block")
			require.Equal(t, slot, status.HeadSlot, "the head slot is the slot of the head root")
		}
	})
}

// A peer that answers slowly with one block at a time advances the search within a page, which counts as progress, and
// the next part continues from the rest of the page.
func TestForwardSyncContinuesAForkPointSearchThroughSlowPartialAnswers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		finish bool
	}{{"links on last part", true}, {"partial answers exhaust the budget", false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newAncestorLookupFixture(t)
				const tipSlot = 301
				slot := uint64(tipSlot)
				f.pinCurrentSlot(&slot)
				f.tickTo(tipSlot)
				branch := f.linearBranch(f.parent.Block.Slot+100, tipSlot-1, 4)
				tip, _ := f.child(branch[len(branch)-1], tipSlot)
				recordChainTipGap(f.cfg, ancestorPeer, tip, tipSlot-ancestorLookupWindow)
				gap := f.cfg.chainTipGap
				require.NotNil(t, gap)
				f.sentinel.serve = servingChain(1, branch...)
				f.sentinel.onRequest = func(ctx context.Context) {
					_ = common.Sleep(ctx, 5*time.Second)
				}
				for i := range 2 {
					requests := len(f.sentinel.requests)
					require.True(t, gapPartSelected(t, f.cfg))
					require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
					require.Same(t, gap, f.cfg.chainTipGap)
					require.Nil(t, gap.fork)
					if i == 1 {
						require.Greater(t, f.sentinel.requests[requests].start, f.sentinel.requests[0].start)
					}
				}
				if tc.finish {
					f.sentinel.onRequest = nil
				}
				require.True(t, gapPartSelected(t, f.cfg))
				require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
				if tc.finish {
					require.Same(t, gap, f.cfg.chainTipGap)
					require.NotNil(t, gap.fork)
					require.Equal(t, rootOf(t, branch[0]), rootOf(t, gap.fork))
					return
				}
				require.Nil(t, f.cfg.chainTipGap)
				require.False(t, gapPartSelected(t, f.cfg))
				require.Equal(t, slot+4*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
			})
		})
	}
}

// The fork point search keeps the blocks of a page across partial answers, so on a dense branch it sends about one
// request per block.
func TestForwardSyncFindsTheForkPointOfADenseBranchInLinearRequests(t *testing.T) {
	f := newAncestorLookupFixture(t)
	const tipSlot = 160
	slot := uint64(tipSlot)
	f.pinCurrentSlot(&slot)
	f.tickTo(tipSlot)
	branch := f.linearBranch(f.parent.Block.Slot+1, tipSlot-1, 1)
	tip, _ := f.child(branch[len(branch)-1], tipSlot)
	recordChainTipGap(f.cfg, ancestorPeer, tip, tipSlot-ancestorLookupWindow)
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)
	f.sentinel.serve = servingChain(1, branch...)
	require.True(t, gapPartSelected(t, f.cfg))

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

	require.Equal(t, rootOf(t, branch[0]), rootOf(t, gap.fork))
	pages := (tipSlot-int(f.parent.Block.Slot))/maxChainTipRequestCount + 1
	require.LessOrEqual(t, len(f.sentinel.requests), len(branch)+pages)
}

// A block in the slot right below the walked branch that is not the missing parent is on another branch.
func TestForwardSyncEndsAGapWhosePeerServesABlockRightBelowTheBranch(t *testing.T) {
	f := newAncestorLookupFixture(t)
	tip, _ := f.gapBelowTheLookupWindow()
	slot := tip.Block.Slot
	f.pinCurrentSlot(&slot)
	f.tickTo(slot)
	f.process(slot, make(map[common.Hash]error), tip)
	require.True(t, gapPartSelected(t, f.cfg))
	other, _ := f.child(f.parent, tip.Block.Slot-1)
	f.sentinel.serve = servingChain(0, other)

	requests := len(f.sentinel.requests)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, forwardSync(ctx, log.Root(), f.cfg, Args{}))

	require.Nil(t, f.cfg.chainTipGap)
	require.Len(t, f.sentinel.requests, requests+1, "the search ends after one page")
}

// A peer can answer a range request with only its first blocks. The fork point search asks for the rest of the range
// before it decides that the peer serves another branch.
func TestForwardSyncFindsTheForkPointThroughPartialRangeAnswers(t *testing.T) {
	f := newAncestorLookupFixture(t)
	const tipSlot = 301
	slot := uint64(tipSlot)
	f.pinCurrentSlot(&slot)
	f.tickTo(tipSlot)
	branch := f.linearBranch(f.parent.Block.Slot+100, tipSlot, f.cfg.beaconCfg.SlotsPerEpoch)
	f.sentinel.serve = servingChain(0, branch...)
	f.process(tipSlot, make(map[common.Hash]error), branch[len(branch)-1])
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)
	require.True(t, gapPartSelected(t, f.cfg))
	f.sentinel.serve = servingChain(1, branch...)

	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

	require.Same(t, gap, f.cfg.chainTipGap)
	require.Equal(t, rootOf(t, branch[0]), rootOf(t, gap.fork))
}

// The first range holds a child and its successor. Later probes wait for the part deadline.
func (f *envelopeGateFixture) serveGapDownload(t *testing.T, fork *cltypes.SignedBeaconBlock) *chainTipAncestorSentinel {
	t.Helper()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, f.cfg.beaconCfg)
	s := &chainTipAncestorSentinel{t: t, clock: clock, cfg: f.cfg.beaconCfg}
	s.response = f.sentinel.response
	f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), forwardSyncAncestorSentinel{s, &sync.Mutex{}, &[]*sentinelproto.Status{}}, f.cfg.beaconCfg, clock)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	f.graph.insertOnAdd = true
	f.cfg.ethClock = clock
	f.openGap(fork)
	slot := f.full.Block.Slot
	f.cfg.ethClock.(*steppedClock).slot.Store(slot + 3)
	f.cfg.forkChoice.OnTick((slot + 3) * f.cfg.beaconCfg.SecondsPerSlot * 1000)
	child, _ := newChildOnEmptyParent(t, f.cfg.beaconCfg, f.full, slot+1)
	blocks := []*cltypes.SignedBeaconBlock{f.full, child}
	if f.parent != nil {
		blocks = append([]*cltypes.SignedBeaconBlock{f.parent}, blocks...)
	}
	s.serve = servingChain(0, blocks...)
	var answered atomic.Bool
	s.onRequest = func(ctx context.Context) {
		if answered.Swap(true) {
			<-ctx.Done()
		}
	}
	return s
}

func TestForwardSyncGapPartSkipsStoredParent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		f.sign(t, f.full)
		f.graph.envelopes[f.parentRoot] = f.envelope
		s := f.serveGapDownload(t, f.full)
		s.chainTipBatchEnvelopeSentinel.onRequest = stallEnvelopeRequest
		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
		require.Zero(t, s.calls)
		_, imported := f.cfg.forkChoice.GetHeader(rootOf(t, f.full))
		require.True(t, imported)
	})
}

func TestForwardSyncGapPartResumesAfterLateAnchorRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, _ := newAnchorGateFixture(t)
		f.sign(t, f.full)
		s := f.serveGapDownload(t, f.full)
		gap := f.cfg.chainTipGap
		deadline := time.Now().Add(4 * time.Duration(f.cfg.beaconCfg.SecondsPerSlot) * time.Second)
		s.chainTipBatchEnvelopeSentinel.onRequest = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(deadline) - time.Millisecond):
				return nil
			}
		}
		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
		require.True(t, store.HasEnvelope(f.parentRoot))
		require.Empty(t, s.requests)
		require.Same(t, gap, f.cfg.chainTipGap)
		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
		_, imported := store.GetHeader(rootOf(t, f.full))
		require.True(t, imported)
	})
}

func TestForwardSyncGapPartBoundsSiblingFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, _, _ := newAnchorGateFixture(t)
		f.sign(t, f.full)
		s := f.serveGapDownload(t, f.empty)
		s.chainTipBatchEnvelopeSentinel.onRequest = stallEnvelopeRequest
		start := time.Now()
		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
		require.Positive(t, s.calls)
		limit := 4 * time.Duration(f.cfg.beaconCfg.SecondsPerSlot) * time.Second
		require.Less(t, time.Since(start), limit+time.Second)
	})
}

// gapDownloadPart is a gap whose fork point is known, so its next part downloads the branch.
type gapDownloadPart struct {
	*ancestorLookupFixture
	branch    []*cltypes.SignedBeaconBlock
	gap       *chainTipGap
	collector *gloasCollectorTest
}

func newGapDownloadPart(t *testing.T) *gapDownloadPart {
	f := newAncestorLookupFixture(t)
	f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), forwardSyncAncestorSentinel{f.sentinel, &sync.Mutex{}, &[]*sentinelproto.Status{}}, f.cfg.beaconCfg, f.sentinel.clock)
	f.cfg.syncedData = synced_data.NewSyncedDataManager(f.cfg.beaconCfg, true)
	f.engine.supportInsertion = true
	collector := &gloasCollectorTest{}
	f.cfg.blockCollector = collector
	const tipSlot = 301
	clock := &steppedClock{EthereumClock: f.cfg.ethClock, slotsPerEpoch: f.cfg.beaconCfg.SlotsPerEpoch}
	clock.slot.Store(tipSlot)
	f.cfg.ethClock = clock
	f.tickTo(tipSlot)
	branch := f.linearBranch(f.parent.Block.Slot+100, tipSlot, f.cfg.beaconCfg.SlotsPerEpoch)
	f.sentinel.serve = servingChain(0, branch...)
	f.process(tipSlot, make(map[common.Hash]error), branch[len(branch)-1])
	gap := f.cfg.chainTipGap
	require.NotNil(t, gap)
	require.True(t, gapPartSelected(t, f.cfg))
	require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))
	require.Equal(t, rootOf(t, branch[0]), rootOf(t, gap.fork))
	return &gapDownloadPart{ancestorLookupFixture: f, branch: branch, gap: gap, collector: collector}
}

// run runs the download part, in which the peer answers the first request with answer and then waits for the deadline.
func (p *gapDownloadPart) run(t *testing.T, answer ...*cltypes.SignedBeaconBlock) time.Duration {
	var answered atomic.Bool
	p.sentinel.serve = func(_ int, start, count uint64) []*cltypes.SignedBeaconBlock {
		answered.Store(true)
		return servingChain(0, answer...)(0, start, count)
	}
	p.sentinel.onRequest = func(ctx context.Context) {
		if answered.Load() {
			<-ctx.Done()
		}
	}
	require.True(t, gapPartSelected(t, p.cfg))
	started := time.Now()
	require.NoError(t, forwardSync(t.Context(), log.Root(), p.cfg, Args{}))
	return time.Since(started)
}

// A gap part ends at its time limit even when a request is still waiting for an answer. It flushes the block collector
// after the import, before it returns, and the next part continues from the imported blocks.
func TestForwardSyncGapPartEndsAtItsTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newGapDownloadPart(t)
		fork := p.branch[0]

		p.collector.onFlush = func() {
			_, imported := p.cfg.forkChoice.GetHeader(rootOf(t, fork))
			require.True(t, imported, "the flush follows the import")
		}
		// A Gloas block waits for its child, so the answer has the fork block's child too.
		elapsed := p.run(t, fork, p.branch[1])

		limit := 4 * time.Duration(p.cfg.beaconCfg.SecondsPerSlot) * time.Second
		require.GreaterOrEqual(t, elapsed, limit, "the part waits for its deadline")
		require.Less(t, elapsed, limit+time.Second)
		forkRoot, err := fork.Block.HashSSZ()
		require.NoError(t, err)
		_, imported := p.cfg.forkChoice.GetHeader(forkRoot)
		require.True(t, imported)
		require.Equal(t, 1, p.collector.flushCalls, "the imported blocks are written before ForkChoice runs")
		require.NoError(t, p.collector.flushCtx.Err(), "the flush does not use the expired part context")
		require.Same(t, p.gap, p.cfg.chainTipGap)
		require.GreaterOrEqual(t, p.gap.next, fork.Block.Slot)
	})
}

// The execution client has not received the payloads of a part whose flush failed, so the next part downloads the same
// slots again. A part without progress still ends the gap.
func TestForwardSyncGapPartRepeatsAfterAFailedFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newGapDownloadPart(t)
		next := p.gap.next
		p.collector.flushErr = errors.New("busy")

		p.run(t, p.branch[0], p.branch[1])

		require.Equal(t, 1, p.collector.flushCalls)
		require.Same(t, p.gap, p.cfg.chainTipGap)
		require.Equal(t, next, p.gap.next)

		p.run(t)

		require.Nil(t, p.cfg.chainTipGap, "a part without progress ends the gap also when its flush fails")
	})
}

func TestForwardSyncGapPartBoundsFlushRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newGapDownloadPart(t)
		start := p.gap.next
		p.collector.flushErr = errors.New("busy")
		for range 2 {
			p.run(t, p.branch[:2]...)
			require.Same(t, p.gap, p.cfg.chainTipGap)
			require.Equal(t, start, p.gap.next)
		}
		p.run(t, p.branch[:2]...)
		require.Equal(t, 3, p.collector.flushCalls)
		require.Nil(t, p.cfg.chainTipGap)
		require.Equal(t, p.cfg.ethClock.GetCurrentSlot()+4*p.cfg.beaconCfg.SlotsPerEpoch, p.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
	})
}

func TestForwardSyncGapPartResetsFlushRetriesAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newGapDownloadPart(t)
		p.collector.flushErr = errors.New("busy")
		for range 2 {
			p.run(t, p.branch[:2]...)
		}
		p.collector.flushErr = nil
		p.run(t, p.branch[:2]...)
		require.Equal(t, p.branch[0].Block.Slot, p.gap.next)
		p.collector.flushErr = errors.New("busy")
		second, _ := p.child(p.branch[0], p.branch[0].Block.Slot+1)
		third, _ := p.child(second, second.Block.Slot+1)
		p.run(t, second, third)
		require.Same(t, p.gap, p.cfg.chainTipGap)
		require.Equal(t, p.branch[0].Block.Slot, p.gap.next)
	})
}

// A batch that fails or is retried after it imported a block does not move the download cursor, so the part made no
// progress, but the custody backfill still covers the imported block.
func TestForwardSyncGapPartBackfillsABlockImportedBeforeAFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "invalid block", err: errors.New("invalid block")},
		{name: "missing segment", err: forkchoice.ErrMissingSegment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newGapDownloadPart(t)
				fork, bad := p.branch[0], p.branch[1]
				p.graph.addErr = map[common.Hash]error{rootOf(t, bad): tc.err}
				peerDas := das_mock_services.NewMockPeerDas(gomock.NewController(t))
				peerDas.EXPECT().BackfillCustodyColumns(p.gap.next, fork.Block.Slot).Times(1)
				p.cfg.peerDas = peerDas

				p.run(t, fork, bad, p.branch[2])

				_, imported := p.cfg.forkChoice.GetHeader(rootOf(t, fork))
				require.True(t, imported)
				require.Nil(t, p.cfg.chainTipGap, "the download cursor stays at the part's start, so the part made no progress")
			})
		})
	}
}

// A block that fork choice accepted counts as imported when its envelope then fails, while the retry cursor stays.
func TestProcessDownloadedBlockBatchesCountsABlockWhoseEnvelopeFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newGapDownloadPart(t)
		fork := p.branch[0]
		start := p.gap.next

		progress, imported, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), p.cfg, start, false,
			[]*cltypes.SignedBeaconBlock{fork}, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{rootOf(t, fork): nil})

		require.ErrorIs(t, err, network2.ErrUnattributableProcess)
		require.Equal(t, start, progress)
		require.Equal(t, fork.Block.Slot, imported)
	})
}

// A fork point search that gets no answer before its time limit made no progress, so the gap ends. The peer did not
// show an unlinked branch, so the next gap waits for the short back-off.
func TestForwardSyncEndsAGapWhoseForkPointSearchStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAncestorLookupFixture(t)
		tip, _ := f.gapBelowTheLookupWindow()
		slot := tip.Block.Slot
		f.pinCurrentSlot(&slot)
		f.tickTo(slot)
		f.process(slot, make(map[common.Hash]error), tip)
		require.True(t, gapPartSelected(t, f.cfg))
		f.sentinel.onRequest = func(ctx context.Context) { <-ctx.Done() }

		require.NoError(t, forwardSync(t.Context(), log.Root(), f.cfg, Args{}))

		require.Nil(t, f.cfg.chainTipGap)
		require.Equal(t, slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
	})
}
