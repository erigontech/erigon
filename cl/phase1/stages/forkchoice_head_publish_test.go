package stages

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

type signalingHeadPublish struct {
	synced_data.SyncedData
	published chan common.Hash
}

func (s *signalingHeadPublish) OnOwnedHeadStateWithBlockRoot(newState *state.CachingBeaconState, blockRoot common.Hash) error {
	err := s.SyncedData.OnOwnedHeadStateWithBlockRoot(newState, blockRoot)
	s.published <- blockRoot
	return err
}

func withForkchoiceRoutineDeps(t *testing.T, cfg *Cfg, syncedData synced_data.SyncedData) <-chan common.Hash {
	t.Helper()
	published := make(chan common.Hash, 1)
	cfg.syncedData = &signalingHeadPublish{SyncedData: syncedData, published: published}
	cfg.indiciesDB = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg.blobDownloader = &network2.BlobHistoryDownloader{}
	cfg.attestationDataProducer = noOpAttestationDataProducer{}
	cfg.dirs = datadir.New(t.TempDir())
	return published
}

func blockingForkChoice(entered chan<- struct{}, release <-chan struct{}) func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, bool, error) {
	return func(ctx context.Context, _, _, _ common.Hash, _ *engine_types.PayloadAttributes, _ clparams.StateVersion) ([]byte, bool, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, false, nil
	}
}

func receiveWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal(what)
		var zero T
		return zero
	}
}

func headUpdateResult(result string) metrics.Counter {
	return metrics.GetOrCreateCounterVec("caplin_forkchoice_updates_total", []string{"result"}).WithLabelValues(result)
}

func requireOneHeadUpdateResult(t *testing.T, want string, send func()) {
	t.Helper()
	before := make(map[string]float64)
	for _, result := range []string{"valid", "unconfirmed", "busy", "timeout", "syncing", "error"} {
		before[result] = headUpdateResult(result).GetValue()
	}
	before[want]++
	send()
	for result, value := range before {
		require.Equal(t, value, headUpdateResult(result).GetValue(), result)
	}
}

func headTiming(t *testing.T, name string) *dto.Histogram {
	t.Helper()
	var m dto.Metric
	require.NoError(t, metrics.GetOrCreateHistogram(name).Write(&m))
	return m.GetHistogram()
}

func TestForkchoiceRoutineMeasuresHeadTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := &testExecutionEngine{forkChoiceFn: func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, bool, error) {
			time.Sleep(250 * time.Millisecond)
			return nil, false, execution_client.ErrForkChoiceUpdateBusy
		}}
		fixture := newLockOrderFixtureWithConfig(t, 1, engine, common.Hash{0xee}, false, nil)
		cfg := fixture.cfg
		withForkchoiceRoutineDeps(t, cfg, fixture.syncedData)
		cfg.safeUpdatePending = true
		cfg.lastFailedForkChoice = headForkChoiceUpdate(cfg, forkchoice.ForkChoiceNode{Root: fixture.headRoot})
		time.Sleep(2 * time.Second)
		cfg.forkChoiceRetryAt = time.Now().Add(time.Second)

		const age = "caplin_forkchoice_selected_head_age_seconds"
		const dispatch = "caplin_forkchoice_dispatch_delay_seconds"
		const call = "caplin_forkchoice_update_duration_seconds"
		busy := headUpdateResult("busy")
		beforeBusy := busy.GetValue()
		beforeAge, beforeDispatch, beforeCall := headTiming(t, age), headTiming(t, dispatch), headTiming(t, call)

		require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

		require.Equal(t, beforeBusy+1, busy.GetValue())
		require.InDelta(t, 2, headTiming(t, age).GetSampleSum()-beforeAge.GetSampleSum(), 1e-6)
		require.InDelta(t, 1, headTiming(t, dispatch).GetSampleSum()-beforeDispatch.GetSampleSum(), 1e-6)
		require.InDelta(t, 0.25, headTiming(t, call).GetSampleSum()-beforeCall.GetSampleSum(), 1e-6)
	})
}

func TestForkchoiceRoutinePublishesValidatedHeadWhileExecutionAppliesIt(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	engine := &testExecutionEngine{forkChoiceFn: blockingForkChoice(entered, release)}
	fixture := newLockOrderFixtureWithConfig(t, 1, engine, common.Hash{0xee}, false, nil)
	fixture.cfg.forkChoice.MarkPayloadStatus(fixture.headRoot, common.Hash{0xee}, execution_client.PayloadStatusValidated)
	published := withForkchoiceRoutineDeps(t, fixture.cfg, fixture.syncedData)
	done := make(chan error, 1)
	go func() { done <- doForkchoiceRoutine(t.Context(), log.New(), fixture.cfg, Args{}) }()

	receiveWithin(t, entered, "the forkchoice update was not sent")
	root := receiveWithin(t, published, "the head was not published while the execution layer applied it")
	require.Equal(t, fixture.headRoot, root)
	close(release)
	require.NoError(t, receiveWithin(t, done, "the routine did not finish"))
}

// A forward-synced head skipped newPayload, so the forkchoice update is its first execution check.
func TestForkchoiceRoutineWaitsForExecutionOnHeadWithoutValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		engine := &testExecutionEngine{forkChoiceFn: blockingForkChoice(entered, release)}
		fixture := newLockOrderFixtureWithConfig(t, 1, engine, common.Hash{0xee}, false, nil)
		published := withForkchoiceRoutineDeps(t, fixture.cfg, fixture.syncedData)
		done := make(chan error, 1)
		go func() { done <- doForkchoiceRoutine(t.Context(), log.New(), fixture.cfg, Args{}) }()

		receiveWithin(t, entered, "the forkchoice update was not sent")
		select {
		case <-published:
			t.Fatal("a head without a validation verdict was published before the execution layer applied it")
		case <-time.After(300 * time.Millisecond):
		}
		close(release)
		require.Equal(t, fixture.headRoot, receiveWithin(t, published, "the head was not published after the execution layer applied it"))
		require.NoError(t, receiveWithin(t, done, "the routine did not finish"))
	})
}

func TestForkchoiceRoutineReturnsExecutionErrorAfterPublishingValidatedHead(t *testing.T) {
	wantErr := errors.New("execution layer rejected the head")
	engine := &testExecutionEngine{forkChoiceErr: wantErr}
	fixture := newLockOrderFixtureWithConfig(t, 1, engine, common.Hash{0xee}, false, nil)
	fixture.cfg.forkChoice.MarkPayloadStatus(fixture.headRoot, common.Hash{0xee}, execution_client.PayloadStatusValidated)
	published := withForkchoiceRoutineDeps(t, fixture.cfg, fixture.syncedData)

	err := doForkchoiceRoutine(t.Context(), log.New(), fixture.cfg, Args{})

	require.ErrorIs(t, err, wantErr)
	require.Equal(t, fixture.headRoot, receiveWithin(t, published, "the head was not published"))
	// The canonical chain on disk follows the head the API already serves.
	tx, err := fixture.cfg.indiciesDB.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, fixture.headState.Slot())
	require.NoError(t, err)
	require.Equal(t, fixture.headRoot, root)
}

func TestPublishHeadBeforeExecutionOnlyForValidatedPreGloasHeads(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.GloasForkEpoch = beaconCfg.FuluForkEpoch + 10
	beaconCfg.InitializeForkSchedule()
	gloasSlot := beaconCfg.GloasForkEpoch * beaconCfg.SlotsPerEpoch
	for name, tc := range map[string]struct {
		slot    uint64
		status  execution_client.PayloadStatus
		verdict bool
		want    bool
	}{
		"validated pre-Gloas head":         {slot: gloasSlot - 1, status: execution_client.PayloadStatusValidated, verdict: true, want: true},
		"optimistic pre-Gloas head":        {slot: gloasSlot - 1, status: execution_client.PayloadStatusNotValidated, verdict: true},
		"invalidated pre-Gloas head":       {slot: gloasSlot - 1, status: execution_client.PayloadStatusInvalidated, verdict: true},
		"pre-Gloas head without a verdict": {slot: gloasSlot - 1},
		"Gloas head":                       {slot: gloasSlot, status: execution_client.PayloadStatusValidated, verdict: true},
	} {
		t.Run(name, func(t *testing.T) {
			store := mock_services.NewForkChoiceStorageMock(t)
			store.SlotVal = tc.slot
			if tc.verdict {
				store.PayloadStatusByRootMap[common.Hash{1}] = tc.status
			}
			require.Equal(t, tc.want, publishHeadBeforeExecution(&beaconCfg, store, common.Hash{1}))
		})
	}
}

type publishingOnStateTake struct {
	synced_data.SyncedData
	publish func()
}

func (s *publishingOnStateTake) TakeSpareHeadState() *state.CachingBeaconState {
	if s.publish != nil {
		publish := s.publish
		s.publish = nil
		publish()
	}
	return s.SyncedData.TakeSpareHeadState()
}

func newSupersededInstallFixture(t *testing.T) (cfg *Cfg, staleRoot common.Hash, publish, importNewHead func()) {
	t.Helper()
	cfg, graph, newHeadRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusNotValidated, false)
	newHead := graph.parents[newHeadRoot]
	envelope := graph.envelopes[newHeadRoot]
	delete(graph.parents, newHeadRoot)
	graph.insertOnAdd = true
	setGloasClockAndRPC(t, cfg, newHead.Block.Slot)
	manager := synced_data.NewSyncedDataManager(cfg.beaconCfg, true)
	cfg.syncedData = &publishingOnStateTake{SyncedData: manager}
	cfg.blobDownloader = &network2.BlobHistoryDownloader{}
	cfg.attestationDataProducer = noOpAttestationDataProducer{}
	cfg.dirs = datadir.New(t.TempDir())
	importNewHead = func() {
		require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), newHead, false, false, false))
		cfg.forkChoice.MarkPayloadStatus(newHeadRoot, envelope.Message.Payload.BlockHash, execution_client.PayloadStatusNotValidated)
	}
	publish = func() {
		unlock, err := cfg.forkChoice.LockExecutionHead(t.Context())
		require.NoError(t, err)
		defer unlock()
		importNewHead()
		newHeadState, err := cfg.forkChoice.GetStateAtBlockRoot(newHeadRoot)
		require.NoError(t, err)
		require.NoError(t, manager.OnHeadStateWithBlockRoot(newHeadState, newHeadRoot))
	}
	return cfg, newHead.Block.ParentRoot, publish, importNewHead
}

func TestForkchoiceRoutineRerunsWhenGloasHeadInstallIsSuperseded(t *testing.T) {
	cfg, staleRoot, publish, _ := newSupersededInstallFixture(t)
	cfg.syncedData.(*publishingOnStateTake).publish = publish
	head, headSlot, err := selectForkChoiceHead(cfg)
	require.NoError(t, err)
	require.Equal(t, staleRoot, head.Root)

	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

	require.True(t, cfg.forkChoiceSuperseded, "the pass for the superseded head must ask for another run")
	require.Equal(t, staleRoot, cfg.committedRoot, "the superseded head was already announced, so its pass commits")
	next := ConsensusClStages().Stages[ForkChoice].TransitionFunc(cfg, Args{hasDownloaded: true, atForwardSyncTip: true}, nil)
	require.Equal(t, ForkChoice, next)
	requireCanonicalRoot(t, cfg.indiciesDB, headSlot, staleRoot)
}

func TestForkchoiceRoutineDoesNotWaitForTheExecutionHeadLockInItsTransaction(t *testing.T) {
	useFreshPrecacheValidatorCaches(t)
	cfg, staleRoot, _, _ := newSupersededInstallFixture(t)
	var (
		unlock func()
		locked bool
	)
	cfg.syncedData.(*publishingOnStateTake).publish = func() {
		var release func()
		release, locked = cfg.forkChoice.TryLockExecutionHead()
		if locked {
			unlock = sync.OnceFunc(release)
			t.Cleanup(unlock)
		}
	}
	done := make(chan error, 1)
	go func() { done <- doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}) }()
	require.NoError(t, receiveWithin(t, done, "the pass waits for the execution head lock with its indices transaction open"))
	require.True(t, locked)
	require.True(t, cfg.forkChoiceSuperseded)
	require.Equal(t, staleRoot, cfg.committedRoot)

	unlock()
	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))
	require.False(t, cfg.forkChoiceSuperseded, "the rerun installs the head the busy pass skipped")
	require.Equal(t, staleRoot, cfg.syncedData.HeadRoot())
}

func TestForkchoiceRoutineSendsTheChainReorgOfASupersededGloasPassBeforeItsHead(t *testing.T) {
	cfg, staleRoot, publish, _ := newSupersededInstallFixture(t)
	cfg.syncedData.(*publishingOnStateTake).publish = publish
	_, headSlot, err := selectForkChoiceHead(cfg)
	require.NoError(t, err)
	oldTip := common.Hash{0xc0}
	require.NoError(t, cfg.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		writeTestBlockIndices(t, tx, oldTip, common.Hash{}, common.Hash{0xc1}, headSlot+1, true)
		return beacon_indicies.WriteStateRoot(tx, staleRoot, common.Hash{0xc2})
	}))
	events := make(chan *beaconevents.EventStream, 16)
	subscription := cfg.emitter.State().Subscribe(events)
	defer subscription.Unsubscribe()

	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

	require.True(t, cfg.forkChoiceSuperseded)
	require.NoError(t, cfg.indiciesDB.View(t.Context(), func(tx kv.Tx) error {
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, headSlot+1)
		require.NoError(t, err)
		require.NotEqual(t, oldTip, root, "the superseded pass must commit its canonical update")
		return nil
	}))
	requireChainReorgBeforeHead(t, events, staleRoot)
}

func requireChainReorgBeforeHead(t *testing.T, events chan *beaconevents.EventStream, root common.Hash) {
	t.Helper()
	reorgAt, headAt := -1, -1
	for i := 0; len(events) > 0; i++ {
		evt := <-events
		switch data := evt.Data.(type) {
		case *beaconevents.ChainReorgData:
			if data.NewHeadBlock == root && reorgAt < 0 {
				reorgAt = i
			}
		case *beaconevents.HeadV2Data:
			if data.Data.Block == root && headAt < 0 {
				headAt = i
			}
		}
	}
	require.GreaterOrEqual(t, reorgAt, 0, "the pass must send its chain_reorg")
	require.GreaterOrEqual(t, headAt, 0, "the pass must send its head_v2")
	require.Less(t, reorgAt, headAt, "chain_reorg must come before head_v2")
}

func TestForkchoiceRoutineSendsTheChainReorgOfACommittedGloasPass(t *testing.T) {
	useFreshPrecacheValidatorCaches(t)
	cfg, staleRoot, _, _ := newSupersededInstallFixture(t)
	_, headSlot, err := selectForkChoiceHead(cfg)
	require.NoError(t, err)
	require.NoError(t, cfg.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		writeTestBlockIndices(t, tx, common.Hash{0xc0}, common.Hash{}, common.Hash{0xc1}, headSlot+1, true)
		return beacon_indicies.WriteStateRoot(tx, staleRoot, common.Hash{0xc2})
	}))
	events := make(chan *beaconevents.EventStream, 16)
	subscription := cfg.emitter.State().Subscribe(events)
	defer subscription.Unsubscribe()

	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

	require.False(t, cfg.forkChoiceSuperseded)
	require.Equal(t, staleRoot, cfg.committedRoot)
	require.NotEqual(t, common.Hash{}, cfg.forkChoice.LastExecutionHead())
	require.Equal(t, cfg.forkChoice.LastExecutionHead(), cfg.committedExecutionHead, "the commit must keep the execution hash the stage sent")
	requireChainReorgBeforeHead(t, events, staleRoot)
}

func TestForkchoiceRoutineCommitsTheExecutionHeadItSentNotOneRecordedLater(t *testing.T) {
	useFreshPrecacheValidatorCaches(t)
	cfg, _, _, _ := newSupersededInstallFixture(t)
	var sent common.Hash
	publishedLater := common.Hash{0xd1}
	cfg.syncedData.(*publishingOnStateTake).publish = func() {
		sent = cfg.forkChoice.LastExecutionHead()
		cfg.forkChoice.RecordExecutionHead(publishedLater, nil)
	}

	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

	require.NotEqual(t, common.Hash{}, sent)
	require.Equal(t, publishedLater, cfg.forkChoice.LastExecutionHead())
	require.Equal(t, sent, cfg.committedExecutionHead)
}

func TestForkchoiceRoutineClearsTheSupersededFlagOfAnEarlierPass(t *testing.T) {
	useFreshPrecacheValidatorCaches(t)
	cfg, staleRoot, _, _ := newSupersededInstallFixture(t)
	cfg.forkChoiceSuperseded = true

	require.NoError(t, doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}))

	require.Equal(t, staleRoot, cfg.committedRoot, "the pass must commit")
	require.False(t, cfg.forkChoiceSuperseded)
	require.Equal(t, CleanupAndPruning, ConsensusClStages().Stages[ForkChoice].TransitionFunc(cfg, Args{hasDownloaded: true, atForwardSyncTip: true}, nil))
}

func TestForkchoiceRoutineRerunsWhenTheGloasHeadChangesBeforeTheStageLocksTheExecutionHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, _, _, importNewHead := newSupersededInstallFixture(t)
		engine := cfg.forkChoice.Engine().(*testExecutionEngine)
		stale, headSlot, err := selectForkChoiceHead(cfg)
		require.NoError(t, err)
		staleRoot := stale.Root

		unlock, err := cfg.forkChoice.LockExecutionHead(t.Context())
		require.NoError(t, err)
		routineErr := make(chan error, 1)
		go func() { routineErr <- doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}) }()
		synctest.Wait()
		importNewHead()
		unlock()
		synctest.Wait()

		require.NoError(t, <-routineErr)
		current, _, err := cfg.forkChoice.GetHeadNode()
		require.NoError(t, err)
		require.NotEqual(t, staleRoot, current.Root)
		require.True(t, cfg.forkChoiceSuperseded)
		require.Equal(t, ForkChoice, ConsensusClStages().Stages[ForkChoice].TransitionFunc(cfg, Args{hasDownloaded: true, atForwardSyncTip: true}, nil))
		require.Empty(t, engine.forkChoiceHeads)
		require.Equal(t, common.Hash{}, cfg.forkChoice.LastExecutionHead())
		requireCanonicalRoot(t, cfg.indiciesDB, headSlot, common.Hash{})
	})
}

func TestForkchoiceRoutineReportsTheChainReorgOfTheHeadNodeItSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useFreshPrecacheValidatorCaches(t)
		cfg, graph, headRoot, headBlock, envelope, engine := newGloasCanonicalForkChoiceFixture(t, false)
		cfg.syncedData = synced_data.NewSyncedDataManager(cfg.beaconCfg, true)
		cfg.blobDownloader = &network2.BlobHistoryDownloader{}
		cfg.attestationDataProducer = noOpAttestationDataProducer{}
		cfg.dirs = datadir.New(t.TempDir())
		headSlot := headBlock.Block.Slot
		require.NoError(t, cfg.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
			require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, headBlock, false))
			writeTestBlockIndices(t, tx, common.Hash{0xc0}, common.Hash{}, common.Hash{0xc1}, headSlot+1, true)
			return nil
		}))
		events := make(chan *beaconevents.EventStream, 16)
		subscription := cfg.emitter.State().Subscribe(events)
		defer subscription.Unsubscribe()
		selected, _, err := selectForkChoiceHead(cfg)
		require.NoError(t, err)
		require.Equal(t, forkchoice.ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, selected)
		require.False(t, cfg.forkChoice.IsNodeOptimistic(selected))

		unlock, err := cfg.forkChoice.LockExecutionHead(t.Context())
		require.NoError(t, err)
		routineErr := make(chan error, 1)
		go func() { routineErr <- doForkchoiceRoutine(t.Context(), log.New(), cfg, Args{}) }()
		synctest.Wait()
		graph.envelopes[headRoot] = envelope
		_, retained := cfg.forkChoice.RestoreGloasPayloadStatus(headRoot, envelope.Message.Payload, execution_client.PayloadStatusNotValidated)
		require.True(t, retained)
		unlock()
		require.NoError(t, <-routineErr)

		require.Equal(t, []common.Hash{envelope.Message.Payload.BlockHash}, engine.forkChoiceHeads)
		var reorg *beaconevents.ChainReorgData
		for len(events) > 0 {
			if data, ok := (<-events).Data.(*beaconevents.ChainReorgData); ok && data.NewHeadBlock == headRoot {
				reorg = data
			}
		}
		require.NotNil(t, reorg)
		require.True(t, reorg.ExecutionOptimistic, "the stage sent the unverified FULL payload, so the reorg head is optimistic")
	})
}

func TestForkChoiceStageRerunsBeforeCatchUpWhenGloasHeadWasSuperseded(t *testing.T) {
	cfg := &Cfg{forkChoiceSuperseded: true}
	behind := Args{hasDownloaded: true, atForwardSyncTip: false, seenSlot: 9, targetSlot: 10, peers: 1}
	require.NotEmpty(t, MetaCatchingUp(behind))

	require.Equal(t, ForkChoice, ConsensusClStages().Stages[ForkChoice].TransitionFunc(cfg, behind, nil))
}

func TestNotifyServicesOfHeadSendsTheCurrentGloasPayloadStatus(t *testing.T) {
	cfg, _, headRoot, headBlock, _, engine := newGloasCanonicalForkChoiceFixture(t, true)
	bid := headBlock.Block.Body.GetSignedExecutionPayloadBid().Message
	sampled := forkchoice.ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}

	require.NoError(t, notifyServicesOfHeadErr(t.Context(), log.New(), cfg, sampled, headBlock.Block.Slot))

	require.Equal(t, []common.Hash{bid.BlockHash}, engine.forkChoiceHeads)
}

func TestNotifyServicesOfHeadSendsNothingWhenTheGloasHeadChangedRoot(t *testing.T) {
	cfg, _, _, headBlock, _, engine := newGloasCanonicalForkChoiceFixture(t, true)
	sampled := forkchoice.ForkChoiceNode{Root: headBlock.Block.ParentRoot, PayloadStatus: cltypes.PayloadStatusFull}

	const dispatch = "caplin_forkchoice_dispatch_delay_seconds"
	before := headTiming(t, dispatch).GetSampleCount()
	err := notifyServicesOfHeadErr(t.Context(), log.New(), cfg, sampled, headBlock.Block.Slot)

	require.ErrorIs(t, err, errHeadSuperseded)
	require.Equal(t, before, headTiming(t, dispatch).GetSampleCount())
	require.Empty(t, engine.forkChoiceHeads)
	require.Equal(t, common.Hash{}, cfg.forkChoice.LastExecutionHead())
}

func TestNotifyServicesOfHeadCancelledWhileWaitingForTheExecutionHeadLockSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, _, headRoot, headBlock, _, engine := newGloasCanonicalForkChoiceFixture(t, true)
		sampled := forkchoice.ForkChoiceNode{Root: headRoot, PayloadStatus: cltypes.PayloadStatusEmpty}
		unlock, err := cfg.forkChoice.LockExecutionHead(t.Context())
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- notifyServicesOfHeadErr(ctx, log.New(), cfg, sampled, headBlock.Block.Slot) }()
		synctest.Wait()
		require.Empty(t, done, "notifyServicesOfHead returned while the lock was held")

		cancel()
		synctest.Wait()

		require.ErrorIs(t, <-done, context.Canceled)
		require.Empty(t, engine.forkChoiceHeads)
		unlock()
		again, ok := cfg.forkChoice.TryLockExecutionHead()
		require.True(t, ok, "the cancelled stage must not hold the lock")
		again()
	})
}

type publishingOnInstall struct {
	synced_data.SyncedData
	publish func()
}

func (s *publishingOnInstall) OnOwnedHeadStateWithBlockRoot(newState *state.CachingBeaconState, blockRoot common.Hash) error {
	if s.publish != nil {
		publish := s.publish
		s.publish = nil
		publish()
	}
	return s.SyncedData.OnOwnedHeadStateWithBlockRoot(newState, blockRoot)
}

func TestInstallHeadStateIsOrderedWithGloasPublication(t *testing.T) {
	cfg, _, headRoot, _, _, _ := newGloasCanonicalForkChoiceFixture(t, true)
	headState, err := cfg.forkChoice.GetStateAtBlockRoot(headRoot)
	require.NoError(t, err)
	manager := synced_data.NewSyncedDataManager(cfg.beaconCfg, true)
	publicationSkipped := false
	cfg.syncedData = &publishingOnInstall{SyncedData: manager, publish: func() {
		_, ok := cfg.forkChoice.TryLockExecutionHead()
		publicationSkipped = !ok
	}}

	require.NoError(t, installHeadState(cfg, headState, headRoot))

	require.True(t, publicationSkipped, "publication must find the execution head lock held while the stage installs")
	root, _, ok := manager.StateHead()
	require.True(t, ok)
	require.Equal(t, headRoot, root)
}
