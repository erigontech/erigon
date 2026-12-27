package forkchoice

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestForkChoiceStore creates a minimal ForkChoiceStore for timing tests.
func newTestForkChoiceStore(secondsPerSlot, intervalsPerSlot, slotsPerEpoch, gloasForkEpoch, genesisTime, currentTimeMs uint64) *ForkChoiceStore {
	cfg := &clparams.BeaconChainConfig{
		SecondsPerSlot:           secondsPerSlot,
		IntervalsPerSlot:         intervalsPerSlot,
		SlotsPerEpoch:            slotsPerEpoch,
		GloasForkEpoch:           gloasForkEpoch,
		IzarForkEpoch:            math.MaxUint64,
		GenesisSlot:              0,
		AttestationDueBps:        clparams.AttestationDueBps,
		AggregateDueBps:          clparams.AggregateDueBps,
		SyncMessageDueBps:        clparams.SyncMessageDueBps,
		ContributionDueBps:       clparams.ContributionDueBps,
		AttestationDueBpsGloas:   clparams.AttestationDueBpsGloas,
		AggregateDueBpsGloas:     clparams.AggregateDueBpsGloas,
		SyncMessageDueBpsGloas:   clparams.SyncMessageDueBpsGloas,
		ContributionDueBpsGloas:  clparams.ContributionDueBpsGloas,
		PayloadAttestationDueBps: clparams.PayloadAttestationDueBps,
		ReorgHeadWeightThreshold: clparams.ReorgHeadWeightThreshold,
	}
	f := &ForkChoiceStore{
		genesisTime: genesisTime,
		beaconCfg:   cfg,
	}
	f.timeMs.Store(currentTimeMs)
	f.proposerBoostRoot.Store(common.Hash{})
	return f
}

func TestGetAttestationDueMs_PreGloas(t *testing.T) {
	// Pre-GLOAS: 3333 basis points of 12 seconds rounds to 4000 ms
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)
	require.Equal(t, uint64(4000), f.getAttestationDueMs(0))
	require.Equal(t, uint64(4000), f.getAttestationDueMs(100))
}

func TestGetAttestationDueMs_PostGloas(t *testing.T) {
	// Post-GLOAS: 12 * 2500 / 10 = 3000 ms
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	require.Equal(t, uint64(3000), f.getAttestationDueMs(10))
	require.Equal(t, uint64(3000), f.getAttestationDueMs(100))
	// Pre-GLOAS epoch keeps the pre-GLOAS deadline
	require.Equal(t, uint64(4000), f.getAttestationDueMs(9))
}

func TestGetAggregateDueMs_PreGloas(t *testing.T) {
	// Pre-GLOAS: 12 * 1000 * 2 / 3 = 8000 ms
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)
	require.Equal(t, uint64(8000), f.getAggregateDueMs(0))
}

func TestGetAggregateDueMs_PostGloas(t *testing.T) {
	// Post-GLOAS: 12 * 5000 / 10 = 6000 ms
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	require.Equal(t, uint64(6000), f.getAggregateDueMs(10))
	// Pre-GLOAS epoch
	require.Equal(t, uint64(8000), f.getAggregateDueMs(9))
}

func TestGetSyncMessageDueMs(t *testing.T) {
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	require.Equal(t, f.getAttestationDueMs(5), f.getSyncMessageDueMs(5))
	require.Equal(t, f.getAttestationDueMs(15), f.getSyncMessageDueMs(15))
}

func TestGetContributionDueMs(t *testing.T) {
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	require.Equal(t, f.getAggregateDueMs(5), f.getContributionDueMs(5))
	require.Equal(t, f.getAggregateDueMs(15), f.getContributionDueMs(15))
}

func TestGetPayloadAttestationDueMs(t *testing.T) {
	// 12 * 7500 / 10 = 9000 ms
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	require.Equal(t, uint64(9000), f.getPayloadAttestationDueMs())
}

func TestGetTimingDueMsUsesConfiguredBps(t *testing.T) {
	f := newTestForkChoiceStore(12, 3, 32, 10, 0, 0)
	f.beaconCfg.AttestationDueBps = 2500
	f.beaconCfg.AttestationDueBpsGloas = 1250
	f.beaconCfg.AggregateDueBps = 2000
	f.beaconCfg.AggregateDueBpsGloas = 4000
	f.beaconCfg.SyncMessageDueBps = 3000
	f.beaconCfg.SyncMessageDueBpsGloas = 1500
	f.beaconCfg.ContributionDueBps = 4000
	f.beaconCfg.ContributionDueBpsGloas = 2500
	f.beaconCfg.PayloadAttestationDueBps = 6000

	require.Equal(t, uint64(3000), f.getAttestationDueMs(0))
	require.Equal(t, uint64(1500), f.getAttestationDueMs(10))
	require.Equal(t, uint64(2400), f.getAggregateDueMs(0))
	require.Equal(t, uint64(4800), f.getAggregateDueMs(10))
	require.Equal(t, uint64(3600), f.getSyncMessageDueMs(0))
	require.Equal(t, uint64(1800), f.getSyncMessageDueMs(10))
	require.Equal(t, uint64(4800), f.getContributionDueMs(0))
	require.Equal(t, uint64(3000), f.getContributionDueMs(10))
	require.Equal(t, uint64(7200), f.getPayloadAttestationDueMs())
}

func TestComputeShufflingDependentSlotUsesGenesisInEarlyEpochs(t *testing.T) {
	require.Zero(t, computeShufflingDependentSlot(0, 1, 32))
	require.Zero(t, computeShufflingDependentSlot(1, 1, 32))
	require.Equal(t, uint64(31), computeShufflingDependentSlot(2, 1, 32))
}

// --- recordBlockTimeliness tests ---

func TestRecordBlockTimelinessUsesMilliseconds(t *testing.T) {
	t.Run("pre-Gloas", func(t *testing.T) {
		f := newTestForkChoiceStore(5, 3, 32, math.MaxUint64, 0, 1666)
		block := &cltypes.BeaconBlock{Slot: 0}

		f.recordBlockTimeliness(block, common.Hash{0x01}, f.timeMs.Load())
		timeliness, ok := f.getBlockTimeliness(common.Hash{0x01})
		require.True(t, ok)
		require.True(t, timeliness[clparams.AttestationTimelinessIndex])

		f.timeMs.Store(1700)
		f.recordBlockTimeliness(block, common.Hash{0x02}, f.timeMs.Load())
		timeliness, ok = f.getBlockTimeliness(common.Hash{0x02})
		require.True(t, ok)
		require.False(t, timeliness[clparams.AttestationTimelinessIndex])
	})

	t.Run("Gloas", func(t *testing.T) {
		f := newTestForkChoiceStore(5, 3, 32, 0, 0, 3800)
		blockRoot := common.Hash{0x03}
		f.recordBlockTimeliness(&cltypes.BeaconBlock{Slot: 0}, blockRoot, f.timeMs.Load())

		timeliness, ok := f.getBlockTimeliness(blockRoot)
		require.True(t, ok)
		require.False(t, timeliness[clparams.AttestationTimelinessIndex])
		require.False(t, timeliness[clparams.PtcTimelinessIndex])
	})
}

func TestRecordBlockTimelinessDeadlines(t *testing.T) {
	for _, test := range []struct {
		name            string
		secondsPerSlot  uint64
		gloasForkEpoch  uint64
		genesisTime     uint64
		slot            uint64
		timelinessIndex int
		timelyAtMs      uint64
		lateAtMs        uint64
	}{
		{name: "12s pre-Gloas attestation", secondsPerSlot: 12, gloasForkEpoch: math.MaxUint64, timelinessIndex: clparams.AttestationTimelinessIndex, timelyAtMs: 3999, lateAtMs: 4000},
		{name: "12s pre-Gloas attestation non-zero genesis", secondsPerSlot: 12, gloasForkEpoch: math.MaxUint64, genesisTime: 1606824023, slot: 1, timelinessIndex: clparams.AttestationTimelinessIndex, timelyAtMs: 3999, lateAtMs: 4000},
		{name: "12s Gloas attestation", secondsPerSlot: 12, gloasForkEpoch: 0, timelinessIndex: clparams.AttestationTimelinessIndex, timelyAtMs: 2999, lateAtMs: 3000},
		{name: "12s Gloas PTC", secondsPerSlot: 12, gloasForkEpoch: 0, timelinessIndex: clparams.PtcTimelinessIndex, timelyAtMs: 8999, lateAtMs: 9000},
		{name: "5s Gloas PTC", secondsPerSlot: 5, gloasForkEpoch: 0, timelinessIndex: clparams.PtcTimelinessIndex, timelyAtMs: 3749, lateAtMs: 3750},
		{name: "5s pre-Gloas attestation", secondsPerSlot: 5, gloasForkEpoch: math.MaxUint64, timelinessIndex: clparams.AttestationTimelinessIndex, timelyAtMs: 1666, lateAtMs: 1667},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, check := range []struct {
				name       string
				timeMs     uint64
				wantTimely bool
			}{
				{name: "timely", timeMs: test.timelyAtMs, wantTimely: true},
				{name: "late", timeMs: test.lateAtMs, wantTimely: false},
			} {
				t.Run(check.name, func(t *testing.T) {
					timeMs := test.genesisTime*1000 + test.slot*test.secondsPerSlot*1000 + check.timeMs
					f := newTestForkChoiceStore(test.secondsPerSlot, 3, 32, test.gloasForkEpoch, test.genesisTime, timeMs)
					blockRoot := common.Hash{byte(test.timelinessIndex), byte(check.timeMs), byte(check.timeMs >> 8)}

					f.recordBlockTimeliness(&cltypes.BeaconBlock{Slot: test.slot}, blockRoot, f.timeMs.Load())

					timeliness, ok := f.getBlockTimeliness(blockRoot)
					require.True(t, ok)
					require.Equal(t, check.wantTimely, timeliness[test.timelinessIndex])
				})
			}
		})
	}
}

func TestSlotStartTickDoesNotMakeLateLocalBlockTimely(t *testing.T) {
	f, block, _, _ := buildExAnteStoreBeforeBlocks(t, nil, nil)
	slotStartMs := (f.genesisTime + block.Block.Slot*f.beaconCfg.SecondsPerSlot) * 1000
	f.OnTick(slotStartMs + 5000)
	f.OnTick(slotStartMs)
	require.NoError(t, f.OnBlock(t.Context(), block, true, true, false))

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	assert.False(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.Zero(t, f.ProposerBoostRoot())
}

// onBlockWaitingForLock calls OnBlock while f.mu is held and runs whileWaiting once OnBlock waits for it.
func onBlockWaitingForLock(t *testing.T, f *ForkChoiceStore, block *cltypes.SignedBeaconBlock, whileWaiting func()) {
	t.Helper()
	f.mu.Lock()
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- f.OnBlock(context.Background(), block, false, true, false) }()
	require.Eventually(t, func() bool { return f.blocksProcessing.Load() == 1 }, lockScopeTimeout, time.Millisecond)
	whileWaiting()
	f.mu.Unlock()
	require.NoError(t, awaitOnBlock(t, onBlockDone))
}

// importParent imports the parent of the ex-ante fixture block at the start of its slot, so the
// parent holds the proposer boost.
func importParent(t *testing.T, engine execution_client.ExecutionEngine) (*ForkChoiceStore, *cltypes.SignedBeaconBlock) {
	t.Helper()
	f, parent, _, block := buildExAnteStoreBeforeBlocks(t, engine, nil)
	f.OnTick(slotStartTimeMs(f, parent.Block.Slot))
	require.NoError(t, f.OnBlock(t.Context(), parent, false, true, false))
	return f, block
}

// importBlockWhileTimePasses imports a block of the slot after its parent, entering OnBlock
// 3 s into the slot, and runs duringEL with the block's slot while the EL validates the payload.
func importBlockWhileTimePasses(t *testing.T, duringEL func(f *ForkChoiceStore, slot uint64)) (*ForkChoiceStore, common.Hash) {
	t.Helper()
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	f, block := importParent(t, engine)
	f.OnTick(slotStartTimeMs(f, block.Block.Slot) + 3000)
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- f.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")
	duringEL(f, block.Block.Slot)
	close(releaseEL)
	require.NoError(t, awaitOnBlock(t, onBlockDone))
	root := mustRoot(t, block)
	return f, root
}

// A block that enters the import before the attestation deadline stays timely and gets the boost,
// although the EL returns after the deadline.
func TestBlockTimelinessUsesTimeWhenImportStarts(t *testing.T) {
	f, root := importBlockWhileTimePasses(t, func(f *ForkChoiceStore, slot uint64) {
		f.OnTick(slotStartTimeMs(f, slot) + 4500)
	})

	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.Equal(t, root, f.ProposerBoostRoot())
}

// The slot tick resets the proposer boost, so a block whose slot ends while it is imported must
// not set the boost after that reset.
func TestBlockImportedAcrossSlotTickGetsNoBoost(t *testing.T) {
	f, root := importBlockWhileTimePasses(t, func(f *ForkChoiceStore, slot uint64) {
		f.OnTick(slotStartTimeMs(f, slot+1) + 100)
	})

	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.Zero(t, f.ProposerBoostRoot())
}

// Two ticks can advance the store time to a slot and to the next one, then run their slot-start
// work in the reverse order. The earlier reset finishing last must not let a block of the earlier
// slot set the boost in the later slot.
func TestReversedSlotStartResetsKeepBoostExpired(t *testing.T) {
	f, _ := importBlockWhileTimePasses(t, func(f *ForkChoiceStore, slot uint64) {
		f.OnTick(slotStartTimeMs(f, slot+1) + 100)
		f.runSlotStart(slot)
	})

	assert.Zero(t, f.ProposerBoostRoot())
}

// The slot-start work of a tick into an earlier slot can take f.mu after a timely block of the
// next slot got the boost. It must not remove that boost.
func TestStaleSlotStartKeepsBoostOfNewerSlot(t *testing.T) {
	f, block := importParent(t, nil)
	f.OnTick(slotStartTimeMs(f, block.Block.Slot) + 100)
	require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))
	root := mustRoot(t, block)
	require.Equal(t, root, f.ProposerBoostRoot())

	f.runSlotStart(f.slotAtTimeMs(slotStartTimeMs(f, block.Block.Slot-1) + 100))

	assert.Equal(t, root, f.ProposerBoostRoot())
}

// A tick advances the store time into a slot before it takes f.mu for the slot-start work. A
// timely block of the slot applied in between must get the boost, and that work must keep it.
func TestBlockAppliedBeforePendingSlotStartGetsBoost(t *testing.T) {
	f, block := importParent(t, nil)
	require.NotZero(t, f.ProposerBoostRoot(), "the parent must hold the boost of its slot")
	slotStartMs := slotStartTimeMs(f, block.Block.Slot)
	f.timeMs.Store(slotStartMs + 100)
	require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))
	root := mustRoot(t, block)
	assert.Equal(t, root, f.ProposerBoostRoot())

	f.runSlotStart(f.slotAtTimeMs(slotStartMs + 100))

	assert.Equal(t, root, f.ProposerBoostRoot())
}

// A tick can advance the store time into the block's slot before it takes f.mu. The import must
// already have reset the boost of the previous slot while the EL validates the payload, and the
// timely block must then get the boost.
func TestPendingSlotStartResetRunsBeforeTheBlockImport(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	f, block := importParent(t, engine)
	require.NotZero(t, f.ProposerBoostRoot(), "the parent must hold the boost of its slot")
	f.timeMs.Store(slotStartTimeMs(f, block.Block.Slot) + 100)
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- f.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")
	assert.Zero(t, f.ProposerBoostRoot())
	close(releaseEL)
	require.NoError(t, awaitOnBlock(t, onBlockDone))
	assert.Equal(t, mustRoot(t, block), f.ProposerBoostRoot())
}

// A block that commits after the time reached the next slot must not set the boost while that
// slot's tick still waits for f.mu: a head computed in between would count it.
func TestBlockCommittedAfterNextSlotTimeGetsNoBoost(t *testing.T) {
	f, root := importBlockWhileTimePasses(t, func(f *ForkChoiceStore, slot uint64) {
		f.timeMs.Store(slotStartTimeMs(f, slot+1) + 100)
	})

	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.Zero(t, f.ProposerBoostRoot())
}

// A block called before its slot is admitted only once the store reaches the slot, so it is
// processed at the store time of its admission.
func TestBlockCalledBeforeItsSlotUsesAdmissionTime(t *testing.T) {
	f, block := importParent(t, nil)
	slotStartMs := slotStartTimeMs(f, block.Block.Slot)
	f.OnTick(slotStartMs - 50)
	onBlockWaitingForLock(t, f, block, func() { f.timeMs.Store(slotStartMs + 100) })

	root := mustRoot(t, block)
	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
}

// A block called in its slot keeps the store time of the call while it waits for f.mu.
func TestBlockWaitingForLockUsesCallTime(t *testing.T) {
	f, block := importParent(t, nil)
	slotStartMs := slotStartTimeMs(f, block.Block.Slot)
	f.OnTick(slotStartMs + 3000)
	onBlockWaitingForLock(t, f, block, func() { f.timeMs.Store(slotStartMs + 4500) })

	root := mustRoot(t, block)
	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
}

// The ticker crosses a slot start about 2 ms after it, while an import holds f.mu. Its later ticks must still move
// the store time, so a block called 4.5 s into the slot is late and gets no boost.
func TestBlockCalledWhileAnImportHoldsTheLockAcrossASlotStartUsesTheTickerTime(t *testing.T) {
	f, block := importParent(t, nil)
	slotStartMs := slotStartTimeMs(f, block.Block.Slot)
	f.mu.Lock()
	ticksDone := make(chan struct{})
	go func() { // one goroutine, as the production ticker
		defer close(ticksDone)
		f.OnTick(slotStartMs + 2)
		f.OnTick(slotStartMs + 4500)
	}()
	require.Eventually(t, func() bool { return f.timeMs.Load() == slotStartMs+4500 }, lockScopeTimeout, time.Millisecond,
		"the ticker must not wait for f.mu")
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- f.OnBlock(context.Background(), block, false, true, false) }()
	require.Eventually(t, func() bool { return f.blocksProcessing.Load() == 1 }, lockScopeTimeout, time.Millisecond)
	f.mu.Unlock()
	require.NoError(t, awaitOnBlock(t, onBlockDone))
	awaitSignal(t, ticksDone, "the ticks to finish")

	timeliness, ok := f.getBlockTimeliness(mustRoot(t, block))
	require.True(t, ok)
	assert.False(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.Zero(t, f.ProposerBoostRoot())
}

// A tick that crosses a slot start while f.mu is held returns at once, and the slot-start work runs once f.mu is free.
func TestSlotStartWorkWaitsForTheLockWithoutTheTicker(t *testing.T) {
	f, block := importParent(t, nil)
	slot := block.Block.Slot
	f.mu.Lock()
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		f.OnTick(slotStartTimeMs(f, slot) + 2)
	}()
	awaitSignal(t, tickDone, "the tick to return while f.mu is held")
	require.Less(t, f.slotStartsRunThrough, slot)
	f.mu.Unlock()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.slotStartsRunThrough == slot && f.ProposerBoostRoot() == (common.Hash{})
	}, lockScopeTimeout, time.Millisecond)
}

// A tick that crosses many slot starts while f.mu is held, as at startup, defers their work to one worker, which
// runs all of it once f.mu is free.
func TestTickAcrossManySlotsWhileTheLockIsHeldStartsOneWorker(t *testing.T) {
	f, block := importParent(t, nil)
	const slots = 1000
	last := block.Block.Slot + slots
	f.mu.Lock()
	before := runtime.NumGoroutine()
	f.OnTick(slotStartTimeMs(f, last) + 2)
	f.OnTick(slotStartTimeMs(f, last) + 4000)
	require.LessOrEqual(t, runtime.NumGoroutine()-before, 2, "the deferred slot starts share one worker")
	f.mu.Unlock()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.slotStartsRunThrough == last && f.checkpointPromotionEpoch == f.computeEpochAtSlot(last)
	}, lockScopeTimeout, time.Millisecond)
	require.Eventually(t, func() bool { return !f.deferredSlotStarts.active() }, lockScopeTimeout, time.Millisecond)
}

// A tick that runs a slot start itself sends the queued work without taking f.mu again, so a reader admitted when
// the slot-start work releases f.mu does not hold the ticker back.
func TestTickRunningASlotStartDoesNotTakeTheLockAgain(t *testing.T) {
	f, _ := importParent(t, nil)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	tickMs := slotStartTimeMs(f, epochStart) + 2
	justified := f.JustifiedCheckpoint()
	f.unrealizedJustifiedCheckpoint.Store(solid.Checkpoint{Epoch: justified.Epoch + 1, Root: justified.Root})

	// The epoch-start promotion waits for checkpointStatesMu while the ticker holds f.mu.
	f.checkpointStatesMu.Lock()
	unlockCheckpointStates := sync.OnceFunc(f.checkpointStatesMu.Unlock)
	defer unlockCheckpointStates()
	ticked := make(chan struct{})
	go func() {
		f.OnTick(tickMs)
		close(ticked)
	}()
	require.Eventually(t, func() bool {
		if f.timeMs.Load() != tickMs {
			return false
		}
		if f.mu.TryRLock() {
			f.mu.RUnlock()
			return false
		}
		return true
	}, lockScopeTimeout, time.Millisecond)

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		holdReadLockAfterTheTick(f)
	}()
	// A failed assertion must release the tick before it waits for the reader.
	defer func() {
		unlockCheckpointStates()
		<-readerDone
	}()
	requireGoroutineBlockedIn(t, "holdReadLockAfterTheTick", "sync.runtime_SemacquireRWMutexR")
	unlockCheckpointStates()

	select {
	case <-ticked:
	case <-time.After(time.Second):
		t.Fatal("the tick waited for a reader that took f.mu after the slot-start work")
	}
}

// GetHead runs a slot start that a tick deferred, so it does not return the cached head or keep the boost of the
// previous slot while the worker waits for f.mu.
func TestGetHeadRunsTheDeferredSlotStartFirst(t *testing.T) {
	f, block := importParent(t, nil)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	require.NotZero(t, f.ProposerBoostRoot())

	stale := common.Hash{0xde}
	d := startSlotBeforeItsWork(t, f, block.Block.Slot, true)
	f.mu.Lock()
	f.headHash = stale
	f.mu.Unlock()

	head, _, err := f.GetHeadNode()
	require.NoError(t, err)
	require.NotEqual(t, stale, head.Root)
	require.Zero(t, f.ProposerBoostRoot())
	require.False(t, slotStartsDeferred(d))
}

// Head selection runs a slot start that a tick deferred after GetHead checked for one, so it does not cache a head
// computed with the boost of the previous slot while the worker waits for f.mu. A try call leaves it to the worker.
func TestHeadSelectionRunsASlotStartDeferredAfterTheCacheCheck(t *testing.T) {
	preGloas := func(t *testing.T) (*ForkChoiceStore, uint64) {
		f, block := importParent(t, nil)
		_, _, err := f.GetHeadNode()
		require.NoError(t, err)
		return f, block.Block.Slot
	}
	gloas := func(t *testing.T) (*ForkChoiceStore, uint64) {
		fixture := tests.GetGloasFixture("attestation", false, 0)
		f := newBlockTestStore(t, fixture.PreState)
		for _, block := range fixture.Blocks {
			f.OnTick(slotStartTimeMs(f, block.Block.Slot) + 100)
			require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))
		}
		_, _, err := f.GetHeadNode()
		require.NoError(t, err)
		return f, fixture.Blocks[len(fixture.Blocks)-1].Block.Slot + 1
	}
	// After checkpoint sync, the justified root can be missing from the fork graph.
	anchor := func(t *testing.T) (*ForkChoiceStore, uint64) {
		f, slot := preGloas(t)
		justified := f.JustifiedCheckpoint()
		f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: justified.Epoch, Root: common.Hash{0xab}})
		return f, slot
	}
	for _, tc := range []struct {
		name    string
		store   func(*testing.T) (*ForkChoiceStore, uint64)
		getHead func(f *ForkChoiceStore, try bool) error
	}{
		{name: "pre-Gloas", store: preGloas, getHead: func(f *ForkChoiceStore, try bool) error {
			_, _, err := f.getHead(nil, try)
			return err
		}},
		{name: "Gloas", store: gloas, getHead: func(f *ForkChoiceStore, try bool) error {
			_, _, err := f.getHeadGloas(try)
			return err
		}},
		{name: "anchor", store: anchor, getHead: func(f *ForkChoiceStore, try bool) error {
			_, _, _, err := f.anchorHead(try)
			return err
		}},
	} {
		for _, deferred := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/deferred=%t", tc.name, deferred), func(t *testing.T) {
				f, slot := tc.store(t)
				require.NotZero(t, f.ProposerBoostRoot())
				d := startSlotBeforeItsWork(t, f, slot, deferred)

				require.ErrorIs(t, tc.getHead(f, true), errHeadWouldWait)
				require.Equal(t, deferred, slotStartsDeferred(d))
				require.NotZero(t, f.ProposerBoostRoot())

				require.NoError(t, tc.getHead(f, false))
				require.False(t, slotStartsDeferred(d))
				require.Zero(t, f.ProposerBoostRoot())
			})
		}
	}
}

// startSlotBeforeItsWork moves the store time into slot and clears the cached head, as a tick that has stored the
// time but not run the slot start yet. With deferred, the tick has handed the slot start to a worker that has not
// taken f.mu yet; without it, the tick has not handed it over yet.
func startSlotBeforeItsWork(t *testing.T, f *ForkChoiceStore, slot uint64, deferred bool) *deferredSlotStarts {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headHash = common.Hash{}
	f.timeMs.Store(slotStartTimeMs(f, slot) + 2)
	d := &f.deferredSlotStarts
	if deferred {
		d.pending, d.running = true, true
	}
	return d
}

func slotStartsDeferred(d *deferredSlotStarts) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pending
}

// A tick stores the time before it runs or hands over its slot start. A head selected in between must not count the
// boost of the previous slot, and must not return the head cached in that slot.
func TestHeadSelectedBeforeTheTickHandsOverItsSlotStartDropsThePreviousBoost(t *testing.T) {
	f, block := importParent(t, nil)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	boosted := f.ProposerBoostRoot()
	require.NotZero(t, boosted)
	f.mu.Lock()
	boostedWeight := f.weights[boosted]
	f.mu.Unlock()

	f.timeMs.Store(slotStartTimeMs(f, block.Block.Slot) + 2)
	_, _, err = f.GetHeadNode()
	require.NoError(t, err)

	require.Zero(t, f.ProposerBoostRoot())
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Less(t, f.weights[boosted], boostedWeight)
}

// Head selection takes over the deferred slot starts, runs them up to the current slot and uses that slot: the worker
// then finds nothing left to run and does not clear the head cached under that slot's rules.
func TestHeadSelectionRunsTheDeferredSlotStartsAndUsesTheirSlot(t *testing.T) {
	f, block := importParent(t, nil)
	slot := block.Block.Slot + 2
	d := startSlotBeforeItsWork(t, f, slot, true)

	got, ok := f.lockStoreForHead(false)
	defer f.mu.Unlock()

	require.True(t, ok)
	require.Equal(t, slot, got)
	require.Equal(t, slot, f.slotStartsRunThrough)
	require.False(t, slotStartsDeferred(d))
}

// Ticks can hand over their slot starts in any order. A later slot start runs the earlier ones first, so an epoch-start
// promotion is not lost, and the earlier slot start then runs nothing.
func TestSlotStartRunsTheEarlierSlotStartsFirst(t *testing.T) {
	f, _ := importParent(t, nil)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	justified := f.JustifiedCheckpoint()
	promoted := solid.Checkpoint{Epoch: justified.Epoch + 1, Root: justified.Root}
	f.unrealizedJustifiedCheckpoint.Store(promoted)
	f.timeMs.Store(slotStartTimeMs(f, epochStart+1) + 2)

	f.runSlotStart(epochStart + 1)
	require.Equal(t, promoted, f.JustifiedCheckpoint())

	f.unrealizedJustifiedCheckpoint.Store(solid.Checkpoint{Epoch: promoted.Epoch + 1, Root: justified.Root})
	f.runSlotStart(epochStart)
	require.Equal(t, promoted, f.JustifiedCheckpoint())
}

// An epoch-start promotion run under the anchor fallback's lock can move the justified root into the fork graph. The
// fallback then leaves head selection to the fork-choice rules instead of caching the anchor.
func TestAnchorHeadLeavesAPromotedJustifiedCheckpointToHeadSelection(t *testing.T) {
	f, _ := importParent(t, nil)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	justified := f.JustifiedCheckpoint()
	f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: justified.Epoch, Root: common.Hash{0xab}})
	promoted := solid.Checkpoint{Epoch: justified.Epoch + 1, Root: justified.Root}
	f.unrealizedJustifiedCheckpoint.Store(promoted)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	startSlotBeforeItsWork(t, f, epochStart, true)

	_, _, ok, err := f.anchorHead(false)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, promoted, f.JustifiedCheckpoint())
	require.Zero(t, f.headHash)
}

// A tick that crosses several slots runs all their slot-start work before it sends the queued events, so a stalled
// event subscriber does not hold back the later slot starts.
func TestTickAcrossSlotsRunsEverySlotStartBeforeItSendsEvents(t *testing.T) {
	f, _ := importParent(t, nil)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	f.OnTick(slotStartTimeMs(f, epochStart-2))
	release := make(chan struct{})
	defer close(release)
	sending := make(chan struct{})
	f.mu.Lock()
	f.queueEmit(func() {
		close(sending)
		<-release
	})
	f.mu.Unlock()

	go f.OnTick(slotStartTimeMs(f, epochStart) + 1)
	awaitSignal(t, sending, "the tick to send the stuck event")
	f.OnTick(slotStartTimeMs(f, epochStart) + 500)
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.checkpointPromotionEpoch == f.computeEpochAtSlot(epochStart)
	}, time.Second, time.Millisecond, "the epoch start must run while the event of an earlier slot is stuck")
}

// After the spec-test time moves back, the worker runs no deferred slot start after the new time; running one would
// reset the proposer boost and promote checkpoints for a later slot.
func TestDeferredSlotStartsRunNoSlotAfterTheSpecTestTimeMovedBack(t *testing.T) {
	f, _ := importParent(t, nil)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	slot := epochStart - 2
	f.OnTick(slotStartTimeMs(f, slot))
	startSlotBeforeItsWork(t, f, slot+5, true)

	f.SetTimeForSpecTest(slotStartTimeMs(f, slot))
	f.runDeferredSlotStarts()

	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, slot, f.slotStartsRunThrough)
	require.Equal(t, f.computeEpochAtSlot(slot), f.checkpointPromotionEpoch)
}

// TryGetHeadNode leaves a deferred slot start to the worker: an epoch-start promotion can wait for checkpointStatesMu.
func TestTryGetHeadLeavesADeferredSlotStartToTheWorker(t *testing.T) {
	f, _ := importParent(t, nil)
	epochStart := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(f.Slot()) + 1)
	justified := f.JustifiedCheckpoint()
	f.unrealizedJustifiedCheckpoint.Store(solid.Checkpoint{Epoch: justified.Epoch + 1, Root: justified.Root})
	d := startSlotBeforeItsWork(t, f, epochStart, true)

	f.checkpointStatesMu.Lock()
	defer f.checkpointStatesMu.Unlock()
	done := make(chan bool, 1)
	go func() {
		_, ok := f.TryGetHeadNode()
		done <- ok
	}()
	select {
	case ok := <-done:
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("TryGetHeadNode waited for checkpointStatesMu")
	}
	require.True(t, slotStartsDeferred(d))
}

func holdReadLockAfterTheTick(f *ForkChoiceStore) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	time.Sleep(2 * time.Second)
}

// requireGoroutineBlockedIn waits until the stack of a goroutine contains all the given frames.
func requireGoroutineBlockedIn(t *testing.T, frames ...string) {
	t.Helper()
	require.Eventually(t, func() bool {
		buf := make([]byte, 1<<20)
		for n := runtime.Stack(buf, true); ; n = runtime.Stack(buf, true) {
			if n < len(buf) {
				buf = buf[:n]
				break
			}
			buf = make([]byte, 2*len(buf))
		}
		for stack := range strings.SplitSeq(string(buf), "\n\n") {
			if !slices.ContainsFunc(frames, func(frame string) bool { return !strings.Contains(stack, frame) }) {
				return true
			}
		}
		return false
	}, lockScopeTimeout, time.Millisecond)
}

// The deferred slot-start worker sends the queued events after it stops, so an event stuck on a stalled subscriber
// does not keep later ticks from running their slot-start work.
func TestStalledEventSubscriberDoesNotStopLaterSlotStarts(t *testing.T) {
	f, block := importParent(t, nil)
	slot := block.Block.Slot
	release := make(chan struct{})
	defer close(release)
	sending := make(chan struct{})
	f.mu.Lock()
	f.queueEmit(func() {
		close(sending)
		<-release
	})
	f.OnTick(slotStartTimeMs(f, slot) + 2)
	f.mu.Unlock()
	resetSlot := func() uint64 {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.slotStartsRunThrough
	}
	awaitSignal(t, sending, "the worker to send the stuck event")

	f.OnTick(slotStartTimeMs(f, slot+1) + 2)
	require.Eventually(t, func() bool { return resetSlot() == slot+1 }, lockScopeTimeout, time.Millisecond,
		"the next slot start must run while the earlier event is stuck")
}

// A Gloas block called in its slot whose import takes f.mu after the next slot's tick advanced the
// time must end without the boost, as on_block followed by that tick does.
func TestGloasBlockLockedAfterNextSlotTickEndsWithoutBoost(t *testing.T) {
	importUpToLast := func(t *testing.T) (*ForkChoiceStore, *cltypes.SignedBeaconBlock) {
		fixture := tests.GetGloasFixture("attestation", false, 0)
		f := newBlockTestStore(t, fixture.PreState)
		last := len(fixture.Blocks) - 1
		for _, block := range fixture.Blocks[:last] {
			f.OnTick(slotStartTimeMs(f, block.Block.Slot) + 100)
			require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))
		}
		block := fixture.Blocks[last]
		f.OnTick(slotStartTimeMs(f, block.Block.Slot) + 100)
		return f, block
	}

	serial, serialBlock := importUpToLast(t)
	require.NoError(t, serial.OnBlock(t.Context(), serialBlock, false, true, false))
	root := mustRoot(t, serialBlock)
	require.Equal(t, root, serial.ProposerBoostRoot(), "the fixture block must get the boost in its slot")
	nextSlotMs := slotStartTimeMs(serial, serialBlock.Block.Slot+1) + 100
	serial.OnTick(nextSlotMs)
	require.Zero(t, serial.ProposerBoostRoot())

	f, block := importUpToLast(t)
	onBlockWaitingForLock(t, f, block, func() { f.timeMs.Store(nextSlotMs) })
	timeliness, ok := f.getBlockTimeliness(root)
	require.True(t, ok)
	assert.True(t, timeliness[clparams.AttestationTimelinessIndex])
	assert.True(t, timeliness[clparams.PtcTimelinessIndex])
	f.runSlotStart(f.slotAtTimeMs(nextSlotMs))

	assert.Zero(t, f.ProposerBoostRoot())
}

// Spec test fixtures can move the store time back to an earlier slot, whose blocks must still
// get the proposer boost.
func TestSpecTestTimeMovedBackKeepsProposerBoost(t *testing.T) {
	f, block := importParent(t, nil)
	f.OnTick(slotStartTimeMs(f, block.Block.Slot+3))
	f.SetTimeForSpecTest(slotStartTimeMs(f, block.Block.Slot))
	require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))

	root := mustRoot(t, block)
	assert.Equal(t, root, f.ProposerBoostRoot())
	f.OnTick(slotStartTimeMs(f, block.Block.Slot+1))
	assert.Zero(t, f.ProposerBoostRoot())
}

func TestRecordBlockTimeliness_PreGloas_Timely(t *testing.T) {
	// Pre-GLOAS: block arrives on time (0s into slot)
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x01}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.True(t, timeliness[clparams.AttestationTimelinessIndex], "block should be timely")
	require.False(t, timeliness[clparams.PtcTimelinessIndex], "pre-GLOAS PTC timeliness is always false")
}

func TestRecordBlockTimeliness_PreGloas_Late(t *testing.T) {
	// Pre-GLOAS: block arrives late (5s into slot, threshold 4000ms)
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 5*1000)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x02}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.False(t, timeliness[clparams.AttestationTimelinessIndex], "block should be late")
}

func TestRecordBlockTimeliness_PostGloas_TwoElementVector(t *testing.T) {
	// Post-GLOAS: block arrives at 1s into slot
	// Attestation threshold: 3000ms, PTC threshold: 9000ms
	// 1s = 1000ms < both thresholds → both timely
	f := newTestForkChoiceStore(12, 3, 32, 0, 0, 1*1000)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x03}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.True(t, timeliness[clparams.AttestationTimelinessIndex], "block should be timely (1000ms < 3000ms)")
	// PTC_TIMELINESS_INDEX is now a time-based check: did block arrive before PTC deadline?
	// 1s = 1000ms < 9000ms (PTC threshold) → true
	require.True(t, timeliness[clparams.PtcTimelinessIndex], "block arrived before PTC deadline (1000ms < 9000ms)")
}

func TestRecordBlockTimeliness_PostGloas_AfterPtcDeadline(t *testing.T) {
	// Post-GLOAS: block arrives at 10s into slot
	// Attestation threshold: 3000ms, PTC threshold: 9000ms
	// 10s = 10000ms > both thresholds → both false
	f := newTestForkChoiceStore(12, 3, 32, 0, 0, 10*1000)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x04}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.False(t, timeliness[clparams.AttestationTimelinessIndex], "block should be late (10000ms >= 3000ms)")
	require.False(t, timeliness[clparams.PtcTimelinessIndex], "block after PTC deadline (10000ms >= 9000ms)")
}

func TestRecordBlockTimeliness_PostGloas_BetweenDeadlines(t *testing.T) {
	// Post-GLOAS: block arrives at 5s into slot
	// Attestation threshold: 3000ms → late
	// PTC threshold: 9000ms → timely
	f := newTestForkChoiceStore(12, 3, 32, 0, 0, 5*1000)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x05}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.False(t, timeliness[clparams.AttestationTimelinessIndex], "block late for attestation (5000ms >= 3000ms)")
	require.True(t, timeliness[clparams.PtcTimelinessIndex], "block timely for PTC (5000ms < 9000ms)")
}

func TestRecordBlockTimeliness_LateKnownBlockRecordsFalseVector(t *testing.T) {
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 24*1000) // time=24 → slot 2

	block := &cltypes.BeaconBlock{Slot: 0} // block for slot 0
	blockRoot := common.Hash{0x04}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())

	timeliness, ok := f.getBlockTimeliness(blockRoot)
	require.True(t, ok)
	require.False(t, timeliness[clparams.AttestationTimelinessIndex])
	require.False(t, timeliness[clparams.PtcTimelinessIndex])
}

func TestUpdateProposerBoostRoot_TimelyBlock(t *testing.T) {
	// Timely block (0s into slot) on the head's chain gets the boost
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)
	f.forkGraph = &getFinalizedExecutionHashForkGraph{}

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x10}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())
	f.updateProposerBoostRoot(blockRoot, blockRoot, f.Slot())
	require.Equal(t, blockRoot, f.proposerBoostRoot.Load().(common.Hash))
}

func TestUpdateProposerBoostRoot_LateBlock(t *testing.T) {
	// Late block (5s into slot, threshold 4000ms) should NOT get boost
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 5*1000)

	block := &cltypes.BeaconBlock{Slot: 0}
	blockRoot := common.Hash{0x11}

	f.recordBlockTimeliness(block, blockRoot, f.timeMs.Load())
	f.updateProposerBoostRoot(common.Hash{}, blockRoot, f.Slot())
	require.Equal(t, common.Hash{}, f.proposerBoostRoot.Load().(common.Hash))
}

func TestUpdateProposerBoostRoot_NotOverwritten(t *testing.T) {
	// If proposer boost root is already set, a second timely block should not overwrite it
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)
	f.forkGraph = &getFinalizedExecutionHashForkGraph{}

	firstRoot := common.Hash{0x10}
	secondRoot := common.Hash{0x20}

	block1 := &cltypes.BeaconBlock{Slot: 0}
	block2 := &cltypes.BeaconBlock{Slot: 0}

	f.recordBlockTimeliness(block1, firstRoot, f.timeMs.Load())
	f.updateProposerBoostRoot(firstRoot, firstRoot, f.Slot())
	require.Equal(t, firstRoot, f.proposerBoostRoot.Load().(common.Hash))

	f.recordBlockTimeliness(block2, secondRoot, f.timeMs.Load())
	f.updateProposerBoostRoot(firstRoot, secondRoot, f.Slot())
	require.Equal(t, firstRoot, f.proposerBoostRoot.Load().(common.Hash), "boost root should not be overwritten")

	// But the second block's timeliness should still be recorded
	timeliness, ok := f.getBlockTimeliness(secondRoot)
	require.True(t, ok)
	require.True(t, timeliness[clparams.AttestationTimelinessIndex])
}

// update_proposer_boost_root boosts only a block whose shuffling dependent root is the head's, on every fork.
func TestUpdateProposerBoostRootRequiresTheHeadDependentRoot(t *testing.T) {
	const blockSlot = 100 // epoch 3, dependent slot 63
	forkPoint, onHeadBranch, otherBranch := common.Hash{0xc0}, common.Hash{0xa0}, common.Hash{0xb0}
	head, sameBranchBlock, otherBranchBlock := common.Hash{0xa1}, common.Hash{0xa2}, common.Hash{0xb2}
	for _, test := range []struct {
		name      string
		block     common.Hash
		wantBoost bool
	}{
		{name: "same dependent root", block: sameBranchBlock, wantBoost: true},
		{name: "other dependent root", block: otherBranchBlock},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, blockSlot*12*1000)
			f.beaconCfg.MinSeedLookahead = 1
			cfg := f.beaconCfg
			graph := &getFinalizedExecutionHashForkGraph{
				blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
					onHeadBranch:     testSignedBeaconBlock(cfg, 63, forkPoint),
					otherBranch:      testSignedBeaconBlock(cfg, 63, forkPoint),
					head:             testSignedBeaconBlock(cfg, 99, onHeadBranch),
					sameBranchBlock:  testSignedBeaconBlock(cfg, blockSlot, head),
					otherBranchBlock: testSignedBeaconBlock(cfg, blockSlot, otherBranch),
				},
				headers: map[common.Hash]*cltypes.BeaconBlockHeader{
					forkPoint:        {Slot: 62},
					onHeadBranch:     {Slot: 63},
					otherBranch:      {Slot: 63},
					head:             {Slot: 99},
					sameBranchBlock:  {Slot: blockSlot},
					otherBranchBlock: {Slot: blockSlot},
				},
			}
			linkHeadersToBlocks(graph)
			f.forkGraph = graph

			f.recordBlockTimeliness(&cltypes.BeaconBlock{Slot: blockSlot}, test.block, f.timeMs.Load())
			f.updateProposerBoostRoot(head, test.block, blockSlot)

			if test.wantBoost {
				require.Equal(t, test.block, f.ProposerBoostRoot())
			} else {
				require.Zero(t, f.ProposerBoostRoot())
			}
		})
	}
}

func TestHeadBeforeBlockPreGloasStandsInWithoutCountingVotes(t *testing.T) {
	const blockSlot = 100 // epoch 3, dependent slot 63
	justified, anchorRoot := common.Hash{0x01}, common.Hash{0x02}
	for _, test := range []struct {
		name          string
		justifiedSlot *uint64
		want          common.Hash
	}{
		{name: "justified block at the dependent slot", justifiedSlot: new(uint64(63)), want: justified},
		{name: "justified block not stored", want: anchorRoot},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, blockSlot*12*1000)
			f.beaconCfg.MinSeedLookahead = 1
			graph := &getFinalizedExecutionHashForkGraph{headers: map[common.Hash]*cltypes.BeaconBlockHeader{}, anchorRoot: anchorRoot}
			if test.justifiedSlot != nil {
				graph.headers[justified] = &cltypes.BeaconBlockHeader{Slot: *test.justifiedSlot}
			}
			f.forkGraph = graph
			f.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: justified})

			head, err := f.headBeforeBlockPreGloasLocked(blockSlot)

			require.NoError(t, err)
			require.Equal(t, test.want, head)
		})
	}
}

// --- isHeadWeak tests ---

func TestIsHeadWeak_NoCheckpointState(t *testing.T) {
	// Without a checkpoint state, isHeadWeak returns false (safe default)
	f := newTestForkChoiceStore(12, 3, 32, math.MaxUint64, 0, 0)
	f.justifiedCheckpoint.Store(solid.Checkpoint{})
	require.False(t, f.isHeadWeak(common.Hash{0x01}))
}

func newHeadWeakCommitteeStore(t *testing.T, cacheHeadEpochState bool) (*ForkChoiceStore, common.Hash, *checkpointState) {
	t.Helper()
	f, graph := newHeadSnapshotTestStore()
	cfg := f.beaconCfg
	genesisRoot := f.JustifiedCheckpoint().Root
	headRoot := common.Hash{0xbb}
	headBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	headBlock.Block.Slot = cfg.SlotsPerEpoch + 8
	headBlock.Block.ParentRoot = genesisRoot
	graph.headers[headRoot] = headBlock.SignedBeaconBlockHeader().Header
	graph.blocks[headRoot] = headBlock

	const validators, balance = 64, 1000
	newState := func(shuffled []uint32) *checkpointState {
		cs := &checkpointState{
			beaconConfig:           cfg,
			shuffledSet:            shuffled,
			balances:               make([]uint64, validators),
			actives:                []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
			validatorSetSize:       validators,
			unslashedActiveBalance: validators * balance,
		}
		for i := range cs.balances {
			cs.balances[i] = balance
		}
		return cs
	}
	justifiedSet := make([]uint32, validators)
	headEpochSet := make([]uint32, validators)
	for i := range justifiedSet {
		justifiedSet[i] = uint32(i)
		headEpochSet[i] = validators - 1 - uint32(i)
	}
	justifiedState := newState(justifiedSet)
	f.checkpointStates.Store(f.JustifiedCheckpoint(), justifiedState)
	if cacheHeadEpochState {
		f.checkpointStates.Store(solid.Checkpoint{Epoch: 1, Root: genesisRoot}, newState(headEpochSet))
	}
	return f, headRoot, justifiedState
}

var noAttestations = func(common.Hash) uint64 { return 0 }

// Slot 8 of the epoch holds validators {16, 17} in the justified shuffling
// and {47, 46} in the head epoch shuffling.
func TestIsHeadWeakAddsEquivocatorsFromHeadStateCommittee(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, true)
	f.setUnequivocating(47)
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

func TestIsHeadWeakIgnoresEquivocatorsOutsideHeadStateCommittee(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, true)
	f.setUnequivocating(16)
	require.True(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

func TestIsHeadWeakCountsEquivocatorInactiveInJustifiedState(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, true)
	writeToBitset(justifiedState.actives, 47, false)
	f.setUnequivocating(47)
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

type noAncestorWalkForkGraph struct{ *headSnapshotForkGraph }

func (noAncestorWalkForkGraph) GetHeader(common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	panic("unexpected ancestor walk")
}

func TestIsHeadWeakWithoutEquivocatorsSkipsCommitteeLookup(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, false)
	f.forkGraph = noAncestorWalkForkGraph{f.forkGraph.(*headSnapshotForkGraph)}
	require.True(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

func TestIsHeadWeakUsesConfiguredThreshold(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, false)
	config := *f.beaconCfg
	config.ReorgHeadWeightThreshold = 1
	f.beaconCfg = &config
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, func(common.Hash) uint64 { return 100 }))
}

func TestIsHeadWeakUsesHeadEpochShufflingCaches(t *testing.T) {
	t.Run("decision slot filled", func(t *testing.T) {
		testIsHeadWeakUsesHeadEpochShufflingCaches(t, 1, 1)
	})
	t.Run("decision slot empty", func(t *testing.T) {
		testIsHeadWeakUsesHeadEpochShufflingCaches(t, 2, 1)
	})
	t.Run("MinSeedLookahead 0", func(t *testing.T) {
		testIsHeadWeakUsesHeadEpochShufflingCaches(t, 1, 0)
	})
	t.Run("MinSeedLookahead 2", func(t *testing.T) {
		testIsHeadWeakUsesHeadEpochShufflingCaches(t, 1, 2)
	})
}

func testIsHeadWeakUsesHeadEpochShufflingCaches(t *testing.T, slotsBeforeBoundary, minSeedLookahead uint64) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, false)
	graph := f.forkGraph.(*headSnapshotForkGraph)
	cfg := f.beaconCfg
	cfg.MinSeedLookahead = minSeedLookahead

	decisionRoot := common.Hash{0xdd, 0x01}
	decisionBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	decisionBlock.Block.Slot = cfg.SlotsPerEpoch - slotsBeforeBoundary
	decisionBlock.Block.ParentRoot = f.JustifiedCheckpoint().Root
	graph.headers[decisionRoot] = decisionBlock.SignedBeaconBlockHeader().Header
	graph.blocks[decisionRoot] = decisionBlock

	headParent := decisionRoot
	laterRoot := common.Hash{0xdd, 0x02}
	if minSeedLookahead != 0 {
		laterBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		laterBlock.Block.Slot = cfg.SlotsPerEpoch
		laterBlock.Block.ParentRoot = decisionRoot
		graph.headers[laterRoot] = laterBlock.SignedBeaconBlockHeader().Header
		graph.blocks[laterRoot] = laterBlock
		headParent = laterRoot
	}

	headBlock := graph.blocks[headRoot]
	headBlock.Block.Slot = 2*cfg.SlotsPerEpoch + 8
	headBlock.Block.ParentRoot = headParent
	graph.headers[headRoot] = headBlock.SignedBeaconBlockHeader().Header

	previous := caches.ShuffledIndiciesCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	t.Cleanup(func() { caches.ShuffledIndiciesCacheGlobal = previous })
	headEpochSet := make([]uint32, len(justifiedState.shuffledSet))
	for i := range headEpochSet {
		headEpochSet[i] = uint32(len(headEpochSet) - 1 - i)
	}
	caches.ShuffledIndiciesCacheGlobal.Put(2, decisionRoot, headEpochSet)

	got := f.headEpochCommitteeState(headRoot, headBlock.Block.Slot, justifiedState)
	if minSeedLookahead == 0 {
		require.Same(t, justifiedState, got)
		return
	}
	require.Equal(t, headEpochSet, got.shuffledSet)

	f.setUnequivocating(47)
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))

	caches.ShuffledIndiciesCacheGlobal.Put(2, decisionRoot, justifiedState.shuffledSet)
	require.True(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))

	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	f.checkpointStates.Store(solid.Checkpoint{Epoch: 2, Root: laterRoot}, &checkpointState{beaconConfig: cfg, shuffledSet: headEpochSet})
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

func TestIsHeadWeakFallsBackToJustifiedShuffling(t *testing.T) {
	f, headRoot, justifiedState := newHeadWeakCommitteeStore(t, false)
	f.setUnequivocating(16)
	require.False(t, f.isHeadWeakWith(headRoot, justifiedState, noAttestations))
}

type izarWeakHeadFixture struct {
	store                                     *ForkChoiceStore
	justifiedState                            *checkpointState
	head, boosted, sibling, siblingChild      common.Hash
	headSlotCommittee, justifiedSlotCommittee []uint32
}

func newIzarWeakHeadFixture(t *testing.T, headSlot uint64) *izarWeakHeadFixture {
	t.Helper()
	const validators, balance = 16, uint64(32e9)
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch, cfg.TargetCommitteeSize = 4, 2
	anchorState := state.New(cfg)
	anchorState.SetVersion(clparams.HezeVersion)
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range validators {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(balance)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		if i == 0 {
			v.SetExitEpoch(3)
		}
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, anchorState.AddValidator(v, balance))
		registrations.Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i), TargetIndex: uint64(i), SweepThreshold: 8192})
	}
	anchorState.SetValidatorPQRegistrations(registrations)
	anchorState.SetPreviousEpochParticipation(solid.NewParticipationBitList(validators, int(cfg.ValidatorRegistryLimit)))
	anchorState.SetCurrentEpochParticipation(solid.NewParticipationBitList(validators, int(cfg.ValidatorRegistryLimit)))
	anchorState.SetInactivityScores(make([]uint64, validators))
	anchorState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	require.NoError(t, anchorState.InitializePtcWindow())
	require.NoError(t, transition.DefaultMachine.ProcessSlots(anchorState, cfg.SlotsPerEpoch))
	require.Equal(t, clparams.IzarVersion, anchorState.Version())
	anchorRoot, err := anchorState.BlockRoot()
	require.NoError(t, err)
	justified := solid.Checkpoint{Epoch: 1, Root: anchorRoot}
	anchorState.SetPreviousJustifiedCheckpoint(justified)
	anchorState.SetCurrentJustifiedCheckpoint(justified)

	stateAt := func(slot uint64) *state.CachingBeaconState {
		s, err := anchorState.Copy()
		require.NoError(t, err)
		require.NoError(t, transition.DefaultMachine.ProcessSlots(s, slot))
		return s
	}
	slotCommittee := func(s *state.CachingBeaconState, slot uint64) (members []uint32) {
		for index := range s.CommitteeCount(slot / cfg.SlotsPerEpoch) {
			committee, err := s.GetBeaconCommitee(slot, index)
			require.NoError(t, err)
			members = append(members, committee...)
		}
		return members
	}

	graph := &orbitTestForkGraph{
		anchorRoot: anchorRoot,
		anchorSlot: cfg.SlotsPerEpoch,
		headers:    map[common.Hash]*cltypes.BeaconBlockHeader{anchorRoot: {Slot: cfg.SlotsPerEpoch}},
		blocks:     map[common.Hash]*cltypes.SignedBeaconBlock{},
		states:     map[common.Hash]*state.CachingBeaconState{anchorRoot: anchorState},
		justified:  map[common.Hash]solid.Checkpoint{},
	}
	store, err := NewForkChoiceStore(nil, anchorState, nil, pool.NewOperationsPool(cfg), graph, beaconevents.NewEventEmitter(),
		synced_data.NewSyncedDataManager(cfg, true), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	require.Equal(t, justified, store.JustifiedCheckpoint())

	importBlock := func(root, parent, headBefore common.Hash, slot uint64) {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
		block.Block.Slot, block.Block.ParentRoot, block.Block.ProposerIndex = slot, parent, slot
		block.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
			Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: common.Hash{0xee}, BlockHash: root},
		}
		graph.headers[root] = &cltypes.BeaconBlockHeader{Slot: slot, ParentRoot: parent, ProposerIndex: slot}
		graph.blocks[root], graph.justified[root] = block, justified
		postState := stateAt(slot)
		prepared := preparePostState(postState, block.Block)
		store.mu.Lock()
		defer store.mu.Unlock()
		_, err := store.applyBlockImportLocked(block.Block, root, headBefore, store.timeMs.Load(), postState, prepared)
		require.NoError(t, err)
	}
	fixture := &izarWeakHeadFixture{
		store: store, head: common.Hash{0x0a}, boosted: common.Hash{0x0b}, sibling: common.Hash{0x0c}, siblingChild: common.Hash{0x0d},
		headSlotCommittee:      slotCommittee(stateAt(headSlot), headSlot),
		justifiedSlotCommittee: slotCommittee(anchorState, cfg.SlotsPerEpoch+headSlot%cfg.SlotsPerEpoch),
	}
	store.OnTick(slotStartTimeMs(store, headSlot) + 1)
	importBlock(fixture.head, anchorRoot, anchorRoot, headSlot)
	importBlock(fixture.sibling, anchorRoot, anchorRoot, headSlot)
	voter := fixture.headSlotCommittee[0]
	store.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
		Slot: headSlot, BeaconBlockRoot: fixture.sibling, Target: solid.Checkpoint{Epoch: headSlot / cfg.SlotsPerEpoch, Root: anchorRoot},
	}}, []uint64{uint64(voter)})
	store.OnTick(slotStartTimeMs(store, headSlot+1) + 1)
	importBlock(fixture.boosted, fixture.head, fixture.head, headSlot+1)
	importBlock(fixture.siblingChild, fixture.sibling, fixture.boosted, headSlot+1)
	require.Equal(t, fixture.boosted, store.ProposerBoostRoot())
	fixture.justifiedState, err = store.getCheckpointState(justified)
	require.NoError(t, err)
	return fixture
}

func (x *izarWeakHeadFixture) coreEquivocatorOnlyIn(t *testing.T, committee, other []uint32) uint64 {
	t.Helper()
	for _, index := range slices.Backward(committee) {
		if index != x.headSlotCommittee[0] && x.justifiedState.isForkChoiceVoter(int(index)) && !slices.Contains(other, index) {
			return uint64(index)
		}
	}
	t.Fatal("no core member is in only one of the two committees")
	return 0
}

func TestIzarProposerBoostUsesTheHeadStateCommittee(t *testing.T) {
	for _, test := range []struct {
		name     string
		headSlot uint64
	}{
		{name: "head and boosted block in one epoch", headSlot: 9},
		{name: "boosted block starts the next epoch", headSlot: 11},
	} {
		t.Run(test.name+", equivocator in the head slot committee", func(t *testing.T) {
			x := newIzarWeakHeadFixture(t, test.headSlot)
			x.store.setUnequivocating(x.coreEquivocatorOnlyIn(t, x.headSlotCommittee, x.justifiedSlotCommittee))
			head, _, err := x.store.GetHead(nil)
			require.NoError(t, err)
			require.Equal(t, x.boosted, head, "the head is not weak, so its child keeps the boost")
		})
		t.Run(test.name+", equivocator in the committee of the justified epoch only", func(t *testing.T) {
			x := newIzarWeakHeadFixture(t, test.headSlot)
			x.store.setUnequivocating(x.coreEquivocatorOnlyIn(t, x.justifiedSlotCommittee, x.headSlotCommittee))
			head, _, err := x.store.GetHead(nil)
			require.NoError(t, err)
			require.Equal(t, x.siblingChild, head, "the head is weak and its proposer equivocated, so its child gets no boost")
		})
	}
}

func TestIzarHeadWithoutKeptCommitteeIsNotWeak(t *testing.T) {
	x := newIzarWeakHeadFixture(t, 9)
	x.store.setUnequivocating(x.coreEquivocatorOnlyIn(t, x.justifiedSlotCommittee, x.headSlotCommittee))
	require.True(t, x.store.isHeadWeakWith(x.head, x.justifiedState, noAttestations))
	require.False(t, x.store.isHeadWeakWith(x.siblingChild, x.justifiedState, noAttestations))
}

// runSlotStart runs the slot-start work of currentSlot without advancing the time.
func (f *ForkChoiceStore) runSlotStart(currentSlot uint64) {
	f.mu.Lock()
	f.runSlotStartsLocked(currentSlot)
}

// on_tick runs before on_block, but a tick stores the time before it runs or hands over its slot start. A block
// admitted in between must come after that slot start, so the votes it releases count in the head before the block.
func TestBlockAdmittedBeforeTheDeferredSlotStartRunsItFirst(t *testing.T) {
	f, block := importParent(t, nil)
	checkVote := queueVoteForSlotStart(t, f, block.Block.Slot-1)
	d := startSlotBeforeItsWork(t, f, block.Block.Slot, true)

	require.NoError(t, f.OnBlock(t.Context(), block, false, true, false))

	require.False(t, slotStartsDeferred(d))
	checkVote(block.Block.Slot)
}

// A tick can move the time into the next slot of the same epoch during the admission checks. The checks then run
// again after that slot start.
func TestSlotTickDuringAdmissionRunsThatSlotStartFirst(t *testing.T) {
	f, block := importParent(t, nil)
	slot := block.Block.Slot
	require.Equal(t, f.computeEpochAtSlot(slot), f.computeEpochAtSlot(slot+1))
	f.OnTick(slotStartTimeMs(f, slot) + 100)
	checkVote := queueVoteForSlotStart(t, f, slot)
	f.forkGraph = &equivocationCheckHookForkGraph{
		productionTestForkGraph: f.forkGraph.(productionTestForkGraph),
		hook:                    func() { f.timeMs.Store(slotStartTimeMs(f, slot+1) + 2) }, // the tick's slot start waits for f.mu
	}

	require.NoError(t, f.OnBlockWithEquivocationCheck(t.Context(), block, false, true, false))

	checkVote(slot + 1)
}

// queueVoteForSlotStart queues a vote of voteSlot, which only the next slot start applies. The returned check requires
// the slot starts to have run through slot and the vote to be applied.
func queueVoteForSlotStart(t *testing.T, f *ForkChoiceStore, voteSlot uint64) func(slot uint64) {
	t.Helper()
	vote := LatestMessage{Epoch: f.computeEpochAtSlot(voteSlot), Slot: voteSlot, Root: f.HighestSeenRoot()}
	const voter = 3
	f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
		Slot: voteSlot, BeaconBlockRoot: vote.Root, Target: solid.Checkpoint{Epoch: vote.Epoch},
	}}, []uint64{voter})
	f.mu.Lock()
	pending, _ := f.getLatestMessage(voter)
	f.mu.Unlock()
	require.NotEqual(t, vote, pending)
	return func(slot uint64) {
		t.Helper()
		f.mu.Lock()
		defer f.mu.Unlock()
		require.Equal(t, slot, f.slotStartsRunThrough)
		got, ok := f.getLatestMessage(voter)
		require.True(t, ok)
		require.Equal(t, vote, got)
	}
}
