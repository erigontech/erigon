package stages

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/execution_client/block_collector"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

func TestWaitForExecutionEngineReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
		cfg := &Cfg{executionClient: engine}
		engine.EXPECT().Ready(t.Context()).Return(true, nil)
		start := time.Now()
		ready, err := waitForExecutionEngineToBeFinished(t.Context(), cfg)
		require.NoError(t, err)
		require.True(t, ready)
		require.Zero(t, time.Since(start))

		engine.EXPECT().Ready(t.Context()).Return(false, nil).Times(2)
		engine.EXPECT().Ready(t.Context()).Return(true, nil)
		ready, err = waitForExecutionEngineToBeFinished(t.Context(), cfg)
		require.NoError(t, err)
		require.True(t, ready)
		require.Equal(t, 100*time.Millisecond, time.Since(start))
	})
}

func TestWaitForExecutionEngineTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Cfg{executionClient: &testExecutionEngine{notReady: true}}
		start := time.Now()
		ready, err := waitForExecutionEngineToBeFinished(t.Context(), cfg)
		require.NoError(t, err)
		require.False(t, ready)
		require.Equal(t, 10*time.Second, time.Since(start))
	})
}

func TestWaitForExecutionEngineErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	ready, err := waitForExecutionEngineToBeFinished(ctx, &Cfg{executionClient: engine})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, ready)

	failure := errors.New("engine unavailable")
	engine.EXPECT().Ready(t.Context()).Return(false, failure)
	ready, err = waitForExecutionEngineToBeFinished(t.Context(), &Cfg{executionClient: engine})
	require.ErrorIs(t, err, failure)
	require.False(t, ready)
}

func TestRememberBlockAfterProcess(t *testing.T) {
	require.True(t, rememberBlockAfterProcess(nil))
	require.True(t, rememberBlockAfterProcess(errors.New("invalid block")))
	require.False(t, rememberBlockAfterProcess(fmt.Errorf("retry parent envelope: %w", forkchoice.ErrParentEnvelopePending)))
}

// failingRequestSentinel fails every request, like a peer that keeps rate-limiting us.
type failingRequestSentinel struct {
	sentinelproto.SentinelClient
	calls atomic.Int64
}

func (s *failingRequestSentinel) SendRequest(context.Context, *sentinelproto.RequestData, ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls.Add(1)
	return nil, errors.New("rate limited")
}

func (*failingRequestSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

// TestFetchBlocksFromReqRespPacesRetriesAfterRequestErrors checks that a failed block request is retried
// after a pause. Retrying at once floods the peers with requests until the stage deadline.
func TestFetchBlocksFromReqRespPacesRetriesAfterRequestErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		sentinel := &failingRequestSentinel{}
		clock := eth_clock.NewEthereumClock(0, common.Hash{}, &beaconCfg)
		cfg := &Cfg{rpc: rpc.NewBeaconRpcP2P(t.Context(), sentinel, &beaconCfg, clock)}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		_, err := fetchBlocksFromReqResp(ctx, cfg, 100, 10)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, sentinel.calls.Load(), int64(10), "one second of failures must not turn into a request flood")
	})
}

func TestStartFetchingBlocksMissedByGossipPacesSuccessfulPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		beaconCfg.SecondsPerSlot = 1
		sentinel := &chainTipBatchEnvelopeSentinel{}
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-100, common.Hash{}, &beaconCfg)
		cfg := &Cfg{
			beaconCfg:  &beaconCfg,
			ethClock:   clock,
			forkChoice: &forkchoice.ForkChoiceStore{},
			rpc:        rpc.NewBeaconRpcP2P(t.Context(), sentinel, &beaconCfg, clock),
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1024)
		go func() {
			for range respCh {
			}
		}()

		startFetchingBlocksMissedByGossipAfterSomeTime(ctx, cfg, nil, time.Second/2, respCh, make(chan error, 1))
		close(respCh)

		require.LessOrEqual(t, sentinel.calls, 3, "polls that return no new block must be paced")
	})
}

type rangeStartSentinel struct {
	chainTipBatchEnvelopeSentinel
	starts []uint64
}

func (s *rangeStartSentinel) SendRequest(ctx context.Context, req *sentinelproto.RequestData, opts ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	r := &cltypes.BeaconBlocksByRangeRequest{}
	if err := ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(req.Data), r, clparams.Phase0Version); err == nil {
		s.starts = append(s.starts, r.StartSlot)
	}
	return s.chainTipBatchEnvelopeSentinel.SendRequest(ctx, req, opts...)
}

// A run of skipped slots longer than one request must not make every poll ask for the same empty window.
func TestStartFetchingBlocksMissedByGossipCrossesSkippedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		beaconCfg.SecondsPerSlot = 1
		sentinel := &rangeStartSentinel{}
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-200, common.Hash{}, &beaconCfg)
		cfg := &Cfg{
			beaconCfg:  &beaconCfg,
			ethClock:   clock,
			forkChoice: &forkchoice.ForkChoiceStore{},
			rpc:        rpc.NewBeaconRpcP2P(t.Context(), sentinel, &beaconCfg, clock),
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2700*time.Millisecond)
		defer cancel()
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1024)
		go func() {
			for range respCh {
			}
		}()

		startFetchingBlocksMissedByGossipAfterSomeTime(ctx, cfg, nil, time.Second/2, respCh, make(chan error, 1))
		close(respCh)

		require.GreaterOrEqual(t, len(sentinel.starts), 2)
		require.Equal(t, sentinel.starts[0]+maxChainTipRequestCount, sentinel.starts[1], "the next poll must start after the empty window")
	})
}

func TestStartFetchingBlocksMissedByGossipResumesAcrossAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		beaconCfg.SecondsPerSlot = 1
		sentinel := &rangeStartSentinel{}
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-200, common.Hash{}, &beaconCfg)
		cfg := &Cfg{
			beaconCfg:  &beaconCfg,
			ethClock:   clock,
			forkChoice: &forkchoice.ForkChoiceStore{},
			rpc:        rpc.NewBeaconRpcP2P(t.Context(), sentinel, &beaconCfg, clock),
		}
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1024)
		attempt := func() {
			ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
			defer cancel()
			startFetchingBlocksMissedByGossipAfterSomeTime(ctx, cfg, nil, time.Second/2, respCh, make(chan error, 1))
		}

		attempt()
		last := len(sentinel.starts) - 1
		require.GreaterOrEqual(t, last, 0)
		attempt()

		require.Greater(t, len(sentinel.starts), last+1)
		require.Equal(t, sentinel.starts[last]+maxChainTipRequestCount, sentinel.starts[last+1], "a new attempt must continue past the empty windows")
	})
}

func TestStartFetchingBlocksMissedByGossipKeepsAnUnfetchedWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		beaconCfg.SecondsPerSlot = 1
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-100, common.Hash{}, &beaconCfg)
		cfg := &Cfg{
			beaconCfg:  &beaconCfg,
			ethClock:   clock,
			forkChoice: &forkchoice.ForkChoiceStore{},
			rpc:        rpc.NewBeaconRpcP2P(t.Context(), &failingRequestSentinel{}, &beaconCfg, clock),
		}
		ctx, cancel := context.WithTimeout(t.Context(), 800*time.Millisecond)
		defer cancel()

		startFetchingBlocksMissedByGossipAfterSomeTime(ctx, cfg, nil, time.Second/2, make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1), make(chan error, 1))

		require.Zero(t, cfg.chainTipResumeSlot.Load(), "a window that was never fetched must be asked for again")
	})
}

func TestStartFetchingBlocksMissedByGossipReturnsAfterCancelWithoutErrorReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		beaconCfg.SecondsPerSlot = 1
		sentinel := &failingRequestSentinel{}
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix())-100, common.Hash{}, &beaconCfg)
		cfg := &Cfg{
			beaconCfg:  &beaconCfg,
			ethClock:   clock,
			forkChoice: &forkchoice.ForkChoiceStore{},
			rpc:        rpc.NewBeaconRpcP2P(t.Context(), sentinel, &beaconCfg, clock),
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		respCh := make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock], 1024)
		errCh := make(chan error)
		done := make(chan struct{})
		go func() {
			defer close(done)
			startFetchingBlocksMissedByGossipAfterSomeTime(ctx, cfg, nil, time.Second/2, respCh, errCh)
		}()

		// Cancel only after a request has failed; cancelling during the initial wait returns before the error send.
		require.Eventually(t, func() bool {
			return sentinel.calls.Load() > 0
		}, 5*time.Second, 10*time.Millisecond)
		cancel()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("fetch goroutine did not return after cancellation")
		}
	})
}

// ChainTipSync can wait a slot or longer for the next block, and validators attest to the head the beacon API serves
// meanwhile, so a fork choice head imported by ForwardSync or ChainTipSync, or one that changed when the slot started
// (proposer boost expiry), must be published first.
func TestCatchUpPublishesForkChoiceHeadBeforeChainTipSync(t *testing.T) {
	behind := Args{hasDownloaded: true, peers: 1, seenSlot: 65, seenEpoch: 2, targetSlot: 68, targetEpoch: 1}
	unpublished := behind
	unpublished.headUnpublished = true
	noPeers := unpublished
	noPeers.peers = 0
	atTip := unpublished
	atTip.seenSlot = 68
	atTipPublished := atTip
	atTipPublished.headUnpublished = false
	epochsBehind := unpublished
	epochsBehind.seenSlot, epochsBehind.seenEpoch, epochsBehind.targetEpoch = 3, 0, 1
	epochsBehindAtTip := epochsBehind
	epochsBehindAtTip.atForwardSyncTip = true
	epochsBehindAtTipPublished := epochsBehindAtTip
	epochsBehindAtTipPublished.headUnpublished = false

	tests := []struct {
		name              string
		stage             string
		args              Args
		err               error
		forkChoiceRerunAt time.Time
		want              string
	}{
		{name: "forward sync, head unpublished", stage: ForwardSync, args: unpublished, want: ForkChoice},
		{name: "forward sync, no peers, head unpublished", stage: ForwardSync, args: noPeers, want: ForkChoice},
		{name: "forward sync reached the target, head unpublished", stage: ForwardSync, args: atTip, want: ChainTipSync},
		{name: "forward sync, head published", stage: ForwardSync, args: behind, want: ChainTipSync},
		{name: "forward sync, epochs behind", stage: ForwardSync, args: epochsBehind, want: ForwardSync},
		{name: "forward sync, epochs behind at tip", stage: ForwardSync, args: epochsBehindAtTip, want: ForkChoice},
		{name: "forward sync, epochs behind at tip, head published", stage: ForwardSync, args: epochsBehindAtTipPublished, want: ForkChoice},
		{name: "chain tip timeout, head unpublished", stage: ChainTipSync, args: unpublished, err: context.DeadlineExceeded, want: ForkChoice},
		{name: "chain tip timeout, head published", stage: ChainTipSync, args: behind, err: context.DeadlineExceeded, want: ChainTipSync},
		{name: "chain tip timeout, head published at forward sync tip", stage: ChainTipSync, args: epochsBehindAtTipPublished, err: context.DeadlineExceeded, want: ForkChoice},
		{name: "chain tip reached the target", stage: ChainTipSync, args: atTip, want: ForkChoice},
		{name: "sleep ended at the slot start, head unpublished", stage: SleepForSlot, args: unpublished, want: ForkChoice},
		// ForkChoice may fail to publish; going straight back to ForkChoice would stop fetching blocks.
		{name: "fork choice, head still unpublished", stage: ForkChoice, args: unpublished, want: ChainTipSync},
		{name: "fork choice, epochs behind at forward sync tip", stage: ForkChoice, args: epochsBehindAtTip, want: CleanupAndPruning},
		// CleanupAndPruning reruns ForkChoice for a block that gossip imported during either stage.
		{name: "fork choice at tip, head unpublished", stage: ForkChoice, args: atTip, want: CleanupAndPruning},
		{name: "cleanup and pruning at tip, head unpublished", stage: CleanupAndPruning, args: atTip, want: ForkChoice},
		{name: "cleanup and pruning at tip, head published", stage: CleanupAndPruning, args: atTipPublished, want: SleepForSlot},
		{name: "cleanup and pruning, no peers, head unpublished", stage: CleanupAndPruning, args: noPeers, want: SleepForSlot},
		{name: "cleanup and pruning at tip, rerun just happened", stage: CleanupAndPruning, args: atTip, forkChoiceRerunAt: time.Now(), want: SleepForSlot},
	}
	stages := ConsensusClStages().Stages
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Cfg{forkChoiceRerunAt: tt.forkChoiceRerunAt}
			require.Equal(t, tt.want, stages[tt.stage].TransitionFunc(cfg, tt.args, tt.err))
		})
	}
}

// A publish that keeps failing at the tip must not rerun ForkChoice back to back.
func TestCleanupAndPruningRerunsForkChoiceOncePerInterval(t *testing.T) {
	atTip := Args{hasDownloaded: true, peers: 1, seenSlot: 68, seenEpoch: 2, targetSlot: 68, targetEpoch: 1, headUnpublished: true}
	transition := ConsensusClStages().Stages[CleanupAndPruning].TransitionFunc
	cfg := &Cfg{}

	require.Equal(t, ForkChoice, transition(cfg, atTip, nil))
	require.Equal(t, SleepForSlot, transition(cfg, atTip, nil))
}

// The proposer boost expires when a slot starts, so the head can move without a block. The stage args must tick fork
// choice to the slot they target, even before the fork choice clock ticker reaches it.
func TestStageArgsTickForkChoiceToTheTargetSlot(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig
	const anchorSlot = 100
	genesisTime := uint64(time.Now().Unix()) - (anchorSlot+1)*beaconCfg.SecondsPerSlot
	clock := eth_clock.NewEthereumClock(genesisTime, common.Hash{}, &beaconCfg)
	anchorState := state.New(&beaconCfg)
	anchorState.SetGenesisTime(genesisTime)
	require.NoError(t, anchorState.SetSlot(anchorSlot))
	anchorState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: anchorSlot})
	syncedData := synced_data.NewSyncedDataManager(&beaconCfg, true)
	store := newAnchorForkChoiceStore(t, &beaconCfg, anchorState, nil)
	require.Equal(t, uint64(anchorSlot), store.Slot())
	cfg := &Cfg{
		rpc:        rpc.NewBeaconRpcP2P(t.Context(), &statusSentinel{}, &beaconCfg, clock),
		ethClock:   clock,
		beaconCfg:  &beaconCfg,
		forkChoice: store,
		syncedData: syncedData,
	}

	args := ConsensusClStages().ArgsFunc(t.Context(), cfg)

	require.Equal(t, args.targetSlot, store.Slot())
}

func TestCfgCloseClosesBlockCollector(t *testing.T) {
	collector := block_collector.NewPersistentBlockCollector(log.New(), nil, &clparams.MainnetBeaconConfig, t.TempDir())
	require.NotNil(t, collector)
	cfg := &Cfg{blockCollector: collector}
	require.NoError(t, cfg.Close())
	block := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.ErrorContains(t, collector.AddBlock(block), "database not initialized")
}

func newChainTipListenerFixture(t *testing.T) (*Cfg, *cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg, graph, _, _, block, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	graph.insertOnAdd = true
	cfg.emitter = beaconevents.NewEventEmitter()
	return cfg, block
}

func listenInBackground(ctx context.Context, cfg *Cfg, targetSlot uint64) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- listenToIncomingBlocksUntilANewBlockIsReceived(ctx, ctx, log.Root(), cfg, Args{targetSlot: targetSlot}, make(chan *peers.PeeredObject[[]*cltypes.SignedBeaconBlock]), make(chan error))
	}()
	return done
}

func TestChainTipListenerWakesOnBlockIndicesCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := listenInBackground(ctx, cfg, block.Block.Slot)
		synctest.Wait()

		start := time.Now()
		require.NoError(t, processBlock(ctx, cfg, block, false))

		require.NoError(t, <-done)
		require.Less(t, time.Since(start), chainTipPresenceInterval)
	})
}

func TestChainTipListenerIgnoresCommitsWhileTargetIsNotIndexed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := listenInBackground(ctx, cfg, block.Block.Slot)
		synctest.Wait()
		require.NoError(t, cfg.forkChoice.OnBlock(ctx, block, false, true, false))

		cfg.emitter.NotifyBlockIndicesChanged()
		synctest.Wait()
		require.Empty(t, done, "a commit that does not index the target must not end the wait")
		start := time.Now()
		require.NoError(t, processBlock(ctx, cfg, block, false))

		require.NoError(t, <-done)
		require.Less(t, time.Since(start), chainTipPresenceInterval)
	})
}

func TestChainTipListenerReturnsWhenTargetWasIndexedBeforeListening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.NoError(t, processBlock(ctx, cfg, block, false))
		start := time.Now()

		require.NoError(t, <-listenInBackground(ctx, cfg, block.Block.Slot))

		require.Less(t, time.Since(start), chainTipPresenceInterval)
	})
}

func TestChainTipListenerWakesOnAcceptedBlockBeforeItIsIndexed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := listenInBackground(ctx, cfg, block.Block.Slot)
		synctest.Wait()

		cfg.emitter.NotifyBlockAccepted(common.Hash{})
		synctest.Wait()
		require.Empty(t, done, "a block below the target must not end the wait")
		start := time.Now()
		require.NoError(t, cfg.forkChoice.OnBlock(ctx, block, false, true, false))
		cfg.emitter.NotifyBlockAccepted(common.Hash{})

		require.NoError(t, <-done)
		require.Zero(t, time.Since(start))
	})
}

func TestChainTipListenerReturnsWhenTargetWasAcceptedBeforeListening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.NoError(t, cfg.forkChoice.OnBlock(ctx, block, false, true, false))
		cfg.emitter.NotifyBlockAccepted(cfg.forkChoice.HighestSeenRoot())
		start := time.Now()

		require.NoError(t, <-listenInBackground(ctx, cfg, block.Block.Slot))

		require.Zero(t, time.Since(start))
	})
}

// The pass that a visible block starts before its acceptance has no early head to send.
func TestChainTipListenerWaitsForTheAcceptanceOfAVisibleBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.NoError(t, cfg.forkChoice.OnBlock(ctx, block, false, true, false))
		start := time.Now()
		done := listenInBackground(ctx, cfg, block.Block.Slot)
		synctest.Wait()
		require.Empty(t, done, "a block that is not accepted yet must not end the wait at once")

		cfg.emitter.NotifyBlockAccepted(cfg.forkChoice.HighestSeenRoot())

		require.NoError(t, <-done)
		require.Zero(t, time.Since(start))
	})
}

func TestChainTipListenerFallsBackToTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, block := newChainTipListenerFixture(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		done := listenInBackground(ctx, cfg, block.Block.Slot)
		synctest.Wait()
		start := time.Now()
		require.NoError(t, cfg.forkChoice.OnBlock(ctx, block, false, true, false))

		require.NoError(t, <-done)
		require.LessOrEqual(t, time.Since(start), chainTipPresenceInterval)
	})
}
