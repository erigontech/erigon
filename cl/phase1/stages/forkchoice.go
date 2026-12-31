package stages

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/monitor/shuffling_metrics"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
)

var errBlockIndicesPending = errors.New("block indices are not yet available")

var errHeadSuperseded = errors.New("the head pass must rerun: the fork choice head moved or the execution head lock is held")

func selectForkChoiceHead(cfg *Cfg) (head forkchoice.ForkChoiceNode, headSlot uint64, err error) {
	// Advance the forkchoice store's internal clock so that epoch-boundary
	// checkpoint promotions (unrealized → realized) happen on time.
	cfg.forkChoice.OnTick(utils.SecondsToMilliseconds(cfg.ethClock.GenesisTime() + cfg.ethClock.GetCurrentSlot()*cfg.beaconCfg.SecondsPerSlot))

	head, headSlot, err = cfg.forkChoice.GetHeadWithSyncedHeadState()
	if errors.Is(err, synced_data.ErrNotSynced) {
		head, headSlot, err = cfg.forkChoice.GetHeadNode()
	}
	if err != nil {
		return forkchoice.ForkChoiceNode{}, 0, fmt.Errorf("failed to get head: %w", err)
	}
	// Observe the current slot and epoch in the monitor
	monitor.ObserveCurrentSlot(headSlot)
	monitor.ObserveCurrentEpoch(headSlot / cfg.beaconCfg.SlotsPerEpoch)
	if cfg.sn != nil {
		monitor.ObserveFrozenBlocks(int(cfg.sn.BlocksAvailable()))
		monitor.ObserveFrozenBlobs(int(cfg.sn.FrozenBlobs()))
	}
	return head, headSlot, nil
}

type forkChoiceUpdate struct {
	beaconHead, head, safe, finalized common.Hash
}

// notifyServicesOfHead sends the head's FCU and returns the head node it was sent for, which from Gloas is re-read
// under the execution head lock and may carry a newer payload status than the selected one.
func notifyServicesOfHead(ctx context.Context, logger log.Logger, cfg *Cfg, head forkchoice.ForkChoiceNode, headSlot uint64, selectedAt time.Time) (forkchoice.ForkChoiceNode, error) {
	headRoot := head.Root
	headVersion := cfg.beaconCfg.GetCurrentStateVersion(headSlot / cfg.beaconCfg.SlotsPerEpoch)
	engine := cfg.forkChoice.Engine()
	if engine != nil && cfg.safeUpdatePending && headForkChoiceUpdate(cfg, head) == cfg.lastFailedForkChoice {
		if delay := time.Until(cfg.forkChoiceRetryAt); delay > 0 {
			if err := common.Sleep(ctx, delay); err != nil {
				return head, err
			}
		}
	}
	head, update, fcuErr, err := sendHeadForkChoiceUpdate(ctx, logger, cfg, head, headVersion, selectedAt)
	if err != nil {
		return head, err
	}
	switch {
	case engine == nil:
		cfg.safeUpdatePending = false
	case fcuErr == nil:
		cfg.safeUpdatePending = false
		cfg.forkChoiceRetryAt = time.Time{}
	default:
		if cfg.safeUpdatePending {
			cfg.lastFailedForkChoice = update
			cfg.forkChoiceRetryAt = time.Now().Add(sleepForSlotRewakeInterval)
		}
		switch {
		case errors.Is(fcuErr, execution_client.ErrForkChoiceUpdateTimeout):
			monitor.ForkChoiceTimeout.Inc()
			// A forkchoice update that ran out of time is not a rejection, and sync has no payload
			// to lose by carrying on: the next head will send another one.
			logger.Debug("[Caplin] forkchoice update timed out", "head", headRoot)
		case errors.Is(fcuErr, execution_client.ErrForkChoiceUpdateBusy):
			monitor.ForkChoiceBusy.Inc()
			logger.Debug("[Caplin] forkchoice update was not started", "head", headRoot)
		case errors.Is(fcuErr, execution_client.ErrForkChoiceUpdateSyncing):
			monitor.ForkChoiceSyncing.Inc()
			logger.Debug("[Caplin] forkchoice update deferred", "head", headRoot, "err", fcuErr)
		default:
			monitor.ForkChoiceError.Inc()
			return head, fmt.Errorf("failed to run forkchoice: %w", fcuErr)
		}
	}
	// The stage's payload decision may differ from the poll that woke it.
	// Keep the wake's throttle key current without changing its timestamp.
	cfg.sleepForSlotLastWake.executionHead = update.head

	// Set the status in the RPC
	if err2 := cfg.rpc.SetStatus(
		cfg.forkChoice.FinalizedCheckpoint().Root,
		cfg.forkChoice.FinalizedCheckpoint().Epoch,
		headRoot, headSlot,
	); err2 != nil {
		logger.Warn("Could not set status", "err", err2)
	}
	return head, nil
}

func headForkChoiceUpdate(cfg *Cfg, head forkchoice.ForkChoiceNode) forkChoiceUpdate {
	finalized, safe := cfg.forkChoice.GetExecutionFinalityHashes(head.Root,
		cfg.forkChoice.GetFinalizedExecutionHash(cfg.forkChoice.FinalizedCheckpoint().Root),
		cfg.forkChoice.GetFinalizedExecutionHash(cfg.forkChoice.JustifiedCheckpoint().Root))
	return forkChoiceUpdate{beaconHead: head.Root, head: cfg.forkChoice.GetHeadExecutionHash(head), safe: safe, finalized: finalized}
}

// sendHeadForkChoiceUpdate resolves the head's FCU and sends it, under the execution head lock from Gloas.
func sendHeadForkChoiceUpdate(ctx context.Context, logger log.Logger, cfg *Cfg, head forkchoice.ForkChoiceNode, headVersion clparams.StateVersion, selectedAt time.Time) (sentHead forkchoice.ForkChoiceNode, update forkChoiceUpdate, fcuErr, err error) {
	if headVersion >= clparams.GloasVersion {
		unlock, err := cfg.forkChoice.LockExecutionHead(ctx)
		if err != nil {
			return head, update, nil, fmt.Errorf("failed to lock the execution head: %w", err)
		}
		defer unlock()
		current, _, err := cfg.forkChoice.GetHeadNode()
		if err != nil {
			return head, update, nil, err
		}
		if current.Root != head.Root {
			return head, update, nil, errHeadSuperseded
		}
		head = current
	}
	update = headForkChoiceUpdate(cfg, head)
	if engine := cfg.forkChoice.Engine(); engine != nil {
		logger.Debug("Caplin is sending forkchoice")
		var headValid bool
		monitor.ForkChoiceDispatchDelay.ObserveDuration(selectedAt)
		started := time.Now()
		headValid, fcuErr = engine.ForkChoiceUpdateHead(ctx, update.finalized, update.safe, update.head, headVersion)
		monitor.ForkChoiceUpdateDuration.ObserveDuration(started)
		if headValid {
			monitor.ForkChoiceValid.Inc()
			cfg.forkChoice.OnHeadPayloadValidated(head.Root, update.head)
		} else if fcuErr == nil {
			monitor.ForkChoiceUnconfirmed.Inc()
		}
	}
	cfg.forkChoice.RecordExecutionHead(update.head, fcuErr)
	return head, update, fcuErr, nil
}

// updateCanonicalChainInTheDatabase marks the chain from headRoot back to a canonical
// block or the trusted anchor as canonical, once the required block indices are available.
func updateCanonicalChainInTheDatabase(tx kv.RwTx, headSlot uint64, head forkchoice.ForkChoiceNode, cfg *Cfg) (forkSlot uint64, reorged bool, err error) {
	headRoot := head.Root
	type canonicalEntry struct {
		slot uint64
		root common.Hash
	}
	currentRoot := headRoot
	currentSlot := headSlot
	// The trusted anchor can come from a checkpoint state without block indices.
	anchorRoot := cfg.forkChoice.AnchorRoot()
	// Accepted blocks may not have their indices yet. Wait for the required ancestry
	// before marking the head canonical: later updates stop at that head and would
	// leave any canonical ancestors from the old fork unchanged.
	storedSlot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, headRoot)
	if err != nil {
		return 0, false, fmt.Errorf("failed to read block slot by block root: %w", err)
	}
	if storedSlot == nil && headRoot != anchorRoot {
		return 0, false, fmt.Errorf("%w for %s", errBlockIndicesPending, headRoot)
	}

	// Read the current canonical block root for the given slot
	currentCanonical, err := beacon_indicies.ReadCanonicalBlockRoot(tx, currentSlot)
	if err != nil {
		return 0, false, fmt.Errorf("failed to read canonical block root: %w", err)
	}

	// Capture the actual old canonical tip before any mutations.
	oldHeadSlot, oldHeadRoot, err := beacon_indicies.ReadCanonicalHead(tx)
	if err != nil {
		return 0, false, fmt.Errorf("failed to read canonical head: %w", err)
	}

	// List of new canonical chain entries
	reconnectionRoots := []canonicalEntry{{currentSlot, currentRoot}}

	// Trace back to a canonical block or the trusted anchor.
	for currentRoot != currentCanonical && currentRoot != anchorRoot {
		var newFoundSlot *uint64

		// Read the parent block root
		if currentRoot, err = beacon_indicies.ReadParentBlockRoot(tx, currentRoot); err != nil {
			return 0, false, fmt.Errorf("failed to read parent block root: %w", err)
		}

		// Read the slot for the current block root
		if newFoundSlot, err = beacon_indicies.ReadBlockSlotByBlockRoot(tx, currentRoot); err != nil {
			return 0, false, fmt.Errorf("failed to read block slot by block root: %w", err)
		}
		if newFoundSlot == nil {
			if currentRoot != anchorRoot {
				return 0, false, fmt.Errorf("%w for %s", errBlockIndicesPending, currentRoot)
			}
			header, ok := cfg.forkChoice.GetHeader(anchorRoot)
			if !ok {
				return 0, false, fmt.Errorf("anchor header is not available for %s", anchorRoot)
			}
			newFoundSlot = &header.Slot
		}

		currentSlot = *newFoundSlot

		// Read the canonical block root for the new slot
		currentCanonical, err = beacon_indicies.ReadCanonicalBlockRoot(tx, currentSlot)
		if err != nil {
			return 0, false, fmt.Errorf("failed to read canonical block root: %w", err)
		}

		// Append the current slot and root to the list of reconnection roots
		reconnectionRoots = append(reconnectionRoots, canonicalEntry{currentSlot, currentRoot})
	}

	// Truncate the canonical chain at the current slot
	if err := beacon_indicies.TruncateCanonicalChain(tx, currentSlot); err != nil {
		return 0, false, fmt.Errorf("failed to truncate canonical chain: %w", err)
	}

	// Mark the new canonical chain segments in reverse order
	for _, reconnectionRoot := range slices.Backward(reconnectionRoots) {
		if err := beacon_indicies.MarkRootCanonical(tx, reconnectionRoot.slot, reconnectionRoot.root); err != nil {
			return 0, false, fmt.Errorf("failed to mark root canonical: %w", err)
		}
	}

	// Mark the head slot and root as canonical
	if err := beacon_indicies.MarkRootCanonical(tx, headSlot, headRoot); err != nil {
		return 0, false, fmt.Errorf("failed to mark root canonical: %w", err)
	}

	// A reorg occurred if the fork point (currentSlot) is strictly below the
	// old canonical tip. Normal chain extension lands exactly at oldHeadSlot.
	reorged = oldHeadRoot != (common.Hash{}) && currentSlot < oldHeadSlot

	// The chain_reorg event is about the head that subscribers hold, which can differ from the database tip.
	eventOldRoot, eventOldSlot, commonSlot := oldHeadRoot, oldHeadSlot, currentSlot
	if published := cfg.publishedHead; published != (common.Hash{}) && published != oldHeadRoot {
		if slot, ancestorSlot, ok := commonAncestorSlot(cfg.forkChoice, published, headRoot); ok {
			eventOldRoot, eventOldSlot, commonSlot = published, slot, ancestorSlot
		}
	}
	if eventOldRoot != (common.Hash{}) && commonSlot < eventOldSlot {
		log.Debug("cl reorg", "new_head_slot", headSlot, "fork_slot", commonSlot, "old_head", eventOldRoot, "new_canonical", headRoot)
		// A pass that cannot send it must fail: the head event that follows would hide the reorg for good.
		if err := sendChainReorg(tx, cfg, head, headSlot, eventOldRoot, eventOldSlot-commonSlot); err != nil {
			return 0, false, fmt.Errorf("failed to send chain reorg: %w", err)
		}
	}

	return currentSlot, reorged, nil
}

// commonAncestorSlot returns the slot of block a and of the last block that a and b share. ok is false when fork
// choice does not have the headers to connect them.
func commonAncestorSlot(store forkchoice.ForkChoiceStorageReader, a, b common.Hash) (aSlot, commonSlot uint64, ok bool) {
	headerA, okA := store.GetHeader(a)
	headerB, okB := store.GetHeader(b)
	if !okA || !okB {
		return 0, 0, false
	}
	aSlot = headerA.Slot
	for a != b {
		if headerA.Slot >= headerB.Slot {
			a = headerA.ParentRoot
			headerA, okA = store.GetHeader(a)
		} else {
			b = headerB.ParentRoot
			headerB, okB = store.GetHeader(b)
		}
		if !okA || !okB {
			return 0, 0, false
		}
	}
	return aSlot, headerA.Slot, true
}

func sendChainReorg(tx kv.Tx, cfg *Cfg, head forkchoice.ForkChoiceNode, headSlot uint64, oldHeadRoot common.Hash, depth uint64) error {
	oldStateRoot, err := blockStateRoot(tx, cfg, oldHeadRoot)
	if err != nil {
		return fmt.Errorf("failed to read state root of block %x: %w", oldHeadRoot, err)
	}
	newStateRoot, err := blockStateRoot(tx, cfg, head.Root)
	if err != nil {
		return fmt.Errorf("failed to read state root of block %x: %w", head.Root, err)
	}
	cfg.emitter.SendChainReorg(&beaconevents.ChainReorgData{
		Slot:                headSlot,
		Depth:               depth,
		OldHeadBlock:        oldHeadRoot,
		NewHeadBlock:        head.Root,
		OldHeadState:        oldStateRoot,
		NewHeadState:        newStateRoot,
		Epoch:               headSlot / cfg.beaconCfg.SlotsPerEpoch,
		ExecutionOptimistic: cfg.forkChoice.IsNodeOptimistic(head),
	})
	cfg.publishedHead = head.Root
	return nil
}

// blockStateRoot also serves a block that fork choice has without indices, such as the trusted anchor or a new head.
func blockStateRoot(tx kv.Tx, cfg *Cfg, root common.Hash) (common.Hash, error) {
	stateRoot, err := beacon_indicies.ReadStateRootByBlockRoot(tx, root)
	if err == nil && stateRoot == (common.Hash{}) {
		if header, ok := cfg.forkChoice.GetHeader(root); ok {
			return header.Root, nil
		}
	}
	return stateRoot, err
}

func currentHeadSnapshot(store forkchoice.ForkChoiceStorageReader, isGloas bool) func() (common.Hash, uint64, string, bool, error) {
	return func() (common.Hash, uint64, string, bool, error) {
		head, slot, err := store.GetHeadNode()
		return head.Root, slot, headPayloadStatus(head, isGloas), store.IsNodeOptimistic(head), err
	}
}

func headEventSnapshot(store forkchoice.ForkChoiceStorageReader, headSlot uint64, headRoot common.Hash) (forkchoice.ForkChoiceNode, bool, bool, error) {
	head, slot, err := store.GetHeadNode()
	if err != nil {
		return head, false, false, fmt.Errorf("failed to revalidate head event: %w", err)
	}
	if head.Root != headRoot || slot != headSlot {
		return head, false, false, nil
	}
	return head, true, store.IsNodeOptimistic(head), nil
}

func headPayloadStatus(head forkchoice.ForkChoiceNode, isGloas bool) string {
	if isGloas {
		return beaconevents.PayloadStatusName(head.PayloadStatus)
	}
	return "full"
}

// emitHeadEvent emits the head event with the given head slot, head root, and head state.
func emitHeadEvent(beaconCfg *clparams.BeaconChainConfig, store forkchoice.ForkChoiceStorageReader, emitter *beaconevents.EventEmitter, headSlot uint64, headRoot common.Hash, headState *state.CachingBeaconState) (emitted bool, err error) {
	stateRoot := headState.PeekPreviousStateRoot()
	if stateRoot == (common.Hash{}) {
		if stateRoot, err = headState.HashSSZ(); err != nil {
			return false, fmt.Errorf("failed to hash ssz: %w", err)
		}
	}
	head, current, executionOptimistic, err := headEventSnapshot(store, headSlot, headRoot)
	if err != nil || !current {
		return false, err
	}
	isGloas := beaconCfg.GetCurrentStateVersion(headSlot/beaconCfg.SlotsPerEpoch) >= clparams.GloasVersion
	headEvent, err := beaconevents.BuildHeadV2Data(
		beaconCfg,
		headState,
		headSlot,
		headRoot,
		stateRoot,
		headPayloadStatus(head, isGloas),
		executionOptimistic,
	)
	if err != nil {
		return false, err
	}
	return emitHeadEventsIfCurrent(emitter, headEvent, headSlot, headRoot, stateRoot, currentHeadSnapshot(store, isGloas))
}

func emitHeadEventBeforeStateCopy(beaconCfg *clparams.BeaconChainConfig, store forkchoice.ForkChoiceStorageReader, emitter *beaconevents.EventEmitter, headSlot uint64, headRoot common.Hash) bool {
	head, current, executionOptimistic, err := headEventSnapshot(store, headSlot, headRoot)
	if err != nil || !current {
		return false
	}
	isGloas := beaconCfg.GetCurrentStateVersion(headSlot/beaconCfg.SlotsPerEpoch) >= clparams.GloasVersion
	var headEvent *beaconevents.HeadV2Data
	var stateRoot common.Hash
	err = store.ViewCurrentStateAtBlockRoot(headRoot, func(headState *state.CachingBeaconState) error {
		stateRoot = headState.PeekPreviousStateRoot()
		if stateRoot == (common.Hash{}) {
			return nil
		}
		headEvent, err = beaconevents.BuildHeadV2Data(beaconCfg, headState, headSlot, headRoot, stateRoot, headPayloadStatus(head, isGloas), executionOptimistic)
		return err
	})
	if err != nil || headEvent == nil {
		return false
	}
	emitted, _ := emitHeadEventsIfCurrent(emitter, headEvent, headSlot, headRoot, stateRoot, currentHeadSnapshot(store, isGloas))
	return emitted
}

func emitHeadEventsIfCurrent(emitter *beaconevents.EventEmitter, headEvent *beaconevents.HeadV2Data, headSlot uint64, headRoot, stateRoot common.Hash, getHead func() (common.Hash, uint64, string, bool, error)) (bool, error) {
	var validationErr error
	current := func() bool {
		currentRoot, currentSlot, payloadStatus, executionOptimistic, err := getHead()
		if err != nil {
			validationErr = fmt.Errorf("failed to revalidate head event: %w", err)
			return false
		}
		return currentRoot == headRoot && currentSlot == headSlot && executionOptimistic == headEvent.Data.ExecutionOptimistic && payloadStatus == headEvent.Data.PayloadStatus
	}
	emitted := emitter.EmitHeadEventsIfCurrent(&beaconevents.HeadData{
		Slot:                      headSlot,
		Block:                     headRoot,
		State:                     stateRoot,
		EpochTransition:           headEvent.Data.EpochTransition,
		PreviousDutyDependentRoot: headEvent.Data.CurrentEpochDependentRoot,
		CurrentDutyDependentRoot:  headEvent.Data.NextEpochDependentRoot,
		ExecutionOptimistic:       headEvent.Data.ExecutionOptimistic,
	}, headEvent, current)
	return emitted, validationErr
}

func emitNextPaylodAttributesEvent(cfg *Cfg, headSlot uint64, headRoot common.Hash, s *state.CachingBeaconState) error {
	// Without a payload_attributes subscriber the event goes nowhere, so the state copy is skipped.
	if !cfg.emitter.HasPayloadAttributesSubscribers() {
		return nil
	}
	nextSlot := headSlot + 1
	epoch := cfg.ethClock.GetEpochAtSlot(nextSlot)
	version := cfg.beaconCfg.GetCurrentStateVersion(epoch)
	if version.AfterOrEqual(clparams.GloasVersion) {
		return nil
	}
	// The attributes are those of a block at nextSlot, so they are read from the state at that slot.
	// Within an epoch, slot processing changes none of the fields read here.
	// Across an epoch boundary, epoch processing changes the balances, the pending partial
	// withdrawals and the randao mix of the new epoch, so a copy of the head state is advanced.
	if state.Epoch(s) != epoch {
		advanced, err := s.Copy()
		if err != nil {
			return err
		}
		if err := transition.DefaultMachine.ProcessSlots(advanced, nextSlot); err != nil {
			return err
		}
		s = advanced
	}
	headPayloadHeader := s.LatestExecutionPayloadHeader().Copy()
	randaoMix := s.GetRandaoMixes(epoch)

	proposerIndex, err := s.GetBeaconProposerIndexForSlot(nextSlot)
	if err != nil {
		log.Warn("failed to get proposer index", "err", err)
		return err
	}
	expWithdrawals, err := state.GetExpectedWithdrawals(s, epoch)
	if err != nil {
		return err
	}
	withdrawals := cltypes.ConvertConsensusWithdrawalsToExecutionWithdrawals(expWithdrawals.Withdrawals)
	payloadAttributes := engine_types.PayloadAttributes{
		Timestamp:             hexutil.Uint64(headPayloadHeader.Time + cfg.beaconCfg.SecondsPerSlot),
		PrevRandao:            randaoMix,
		SuggestedFeeRecipient: (common.Address{}), // We can not know this ahead of time
		ParentBeaconBlockRoot: &headRoot,
		Withdrawals:           withdrawals,
	}
	e := &beaconevents.PayloadAttributesData{
		Version: version.String(),
		Data: beaconevents.PayloadAttributesContent{
			ProposerIndex:     proposerIndex,
			ProposalSlot:      nextSlot,
			ParentBlockNumber: &headPayloadHeader.BlockNumber,
			ParentBlockHash:   headPayloadHeader.BlockHash,
			ParentBlockRoot:   headRoot,
			PayloadAttributes: beaconevents.NewPayloadAttributes(version, &payloadAttributes),
		},
	}
	cfg.emitter.State().SendPayloadAttributes(e)
	return nil
}

// writeFinalizedStateFile snappy-encodes st and replaces the finalized-state resume file via a
// same-directory temp file and rename, so a crash mid-write can never leave a truncated file under
// the final name. The rename is atomic on POSIX within one filesystem; on Windows it is best-effort.
// The temp name is fixed rather than randomized so a crash before the rename leaves at most one
// stale temp, reused by the next save.
func writeFinalizedStateFile(dirs datadir.Dirs, st *state.CachingBeaconState) error {
	dat, err := utils.EncodeSSZSnappy(st)
	if err != nil {
		return fmt.Errorf("failed to encode ssz snappy: %w", err)
	}
	if err := os.MkdirAll(dirs.CaplinLatest, 0o755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}
	var rootPath string
	if st.Version() >= clparams.GloasVersion {
		rootFileName := checkpoint_sync.FinalizedStateRootFileName(dat)
		rootPath = filepath.Join(dirs.CaplinLatest, rootFileName)
		rootTmpPath := rootPath + ".tmp"
		stateRoot := st.PeekPreviousStateRoot()
		if err := replaceDurableFile(rootTmpPath, rootPath, checkpoint_sync.EncodeFinalizedStateRoot(dat, stateRoot)); err != nil {
			return fmt.Errorf("failed to replace finalized state root: %w", err)
		}
	}
	tmpName := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName+".tmp")
	statePath := filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
	if err := replaceDurableFile(tmpName, statePath, dat); err != nil {
		return fmt.Errorf("failed to replace finalized state: %w", err)
	}
	if rootPath != "" {
		if err := checkpoint_sync.RemoveObsoleteFinalizedStateRoots(dirs.CaplinLatest, rootPath); err != nil {
			return fmt.Errorf("failed to remove obsolete finalized state roots: %w", err)
		}
		if err := syncDirectory(dirs.CaplinLatest); err != nil {
			return fmt.Errorf("failed to sync finalized state root cleanup: %w", err)
		}
	}
	return nil
}

func replaceDurableFile(tmpPath, finalPath string, data []byte) (err error) {
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, tmp.Close())
		}
		_ = dir.RemoveFile(tmpPath)
	}()
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if syncErr := tmp.Sync(); syncErr != nil {
		return syncErr
	}
	closeErr := tmp.Close()
	closed = true
	if closeErr != nil {
		return closeErr
	}
	if renameErr := os.Rename(tmpPath, finalPath); renameErr != nil {
		return renameErr
	}
	return syncDirectory(filepath.Dir(finalPath))
}

func syncDirectory(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// saveFinalizedStateOnDiskIfNeeded persists the node's own most-recently-finalized state so a
// later restart can resume from a locally-provable, reorg-immune anchor. It reuses the head-state
// save cadence and skips a finalized root that is already saved. The file is only a restart aid, so
// the save is best-effort: a failed lookup or write is logged and leaves savedRoot unchanged, so the
// next save on the cadence retries, and callers go on either way.
func saveFinalizedStateOnDiskIfNeeded(fc forkchoice.ForkChoiceStorageReader, beaconCfg *clparams.BeaconChainConfig, dirs datadir.Dirs, headSlot uint64, savedRoot *common.Hash) {
	epochFrequency := uint64(5)
	if headSlot%(beaconCfg.SlotsPerEpoch*epochFrequency) != 0 {
		return
	}
	finalizedRoot := fc.FinalizedCheckpoint().Root
	if finalizedRoot == *savedRoot {
		return
	}
	st, err := fc.GetStateAtBlockRoot(finalizedRoot)
	if err != nil {
		log.Debug("[Caplin] could not fetch finalized state to persist (non-fatal)", "err", err)
		return
	}
	if st == nil {
		return
	}
	if err := writeFinalizedStateFile(dirs, st); err != nil {
		log.Warn("[Caplin] failed to save finalized state on disk, continuing", "finalizedRoot", finalizedRoot, "slot", st.Slot(), "err", err)
		return
	}
	*savedRoot = finalizedRoot
}

// postForkchoiceOperations performs the post fork choice operations such as updating the head state, producing and caching attestation data,
// these sets of operations can take as long as they need to run, as by-now we are already synced.
func postForkchoiceOperations(tx kv.RwTx, logger log.Logger, cfg *Cfg, headSlot uint64, headRoot common.Hash) error {
	headEventEmitted := emitHeadEventBeforeStateCopy(cfg.beaconCfg, cfg.forkChoice, cfg.emitter, headSlot, headRoot)
	if headEventEmitted {
		cfg.publishedHead = headRoot
	}
	cfg.blobDownloader.SetHeadSlot(headSlot)
	if err := beacon_indicies.WriteHighestFinalized(tx, cfg.forkChoice.FinalizedSlot()); err != nil {
		return err
	}
	var headState *state.CachingBeaconState
	if !headEventEmitted || !gloasHeadStatePublished(cfg, headSlot, headRoot) {
		// Retrieve the head state.
		var err error
		if headState, err = cfg.forkChoice.GetOwnedStateAtBlockRoot(headRoot, cfg.syncedData.TakeSpareHeadState()); err != nil {
			return fmt.Errorf("failed to get state at block root: %w", err)
		}
		// fail-safe check§
		if headState == nil {
			return nil
		}
		// First emit events that depend on the head state.
		if !headEventEmitted {
			emitted, err := emitHeadEvent(cfg.beaconCfg, cfg.forkChoice, cfg.emitter, headSlot, headRoot, headState)
			if err != nil {
				logger.Warn("failed to emit head event", "err", err)
			}
			if emitted {
				cfg.publishedHead = headRoot
			}
		}
		if err := emitNextPaylodAttributesEvent(cfg, headSlot, headRoot, headState); err != nil {
			logger.Warn("failed to emit next payload attributes event", "err", err)
		}

		if _, err = cfg.attestationDataProducer.ProduceAndCacheAttestationData(headState, headRoot, headState.Slot()); err != nil {
			logger.Warn("failed to produce and cache attestation data", "err", err)
		}
	} else if _, cached := cfg.attestationDataProducer.CachedAttestationData(headRoot, headSlot); !cached {
		warmHead := func(headState *state.CachingBeaconState) error {
			_, err := cfg.attestationDataProducer.ProduceAndCacheAttestationData(headState, headRoot, headSlot)
			return err
		}
		headChanged := false
		err := cfg.syncedData.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, root common.Hash, slot uint64) error {
			headChanged = root != headRoot || slot != headSlot
			if headChanged {
				return nil
			}
			return warmHead(headState)
		})
		if err == nil && headChanged {
			err = cfg.forkChoice.ViewStateAtBlockRoot(headRoot, warmHead)
		}
		if err != nil {
			logger.Warn("failed to produce and cache attestation data", "err", err)
		}
	}
	start := time.Now()
	cfg.forkChoice.SetSynced(true) // Now we are synced
	if headState != nil {
		// Update the head state with the new head state
		if err := installHeadState(cfg, headState, headSlot, headRoot); err != nil {
			return fmt.Errorf("failed to set head state: %w", err)
		}
	}
	defer func() {
		logger.Debug("Post forkchoice operations", "duration", time.Since(start))
	}()

	if err := cfg.syncedData.ViewHeadState(func(headState *state.CachingBeaconState) error {
		// Dump the head state on disk for ease of chain reorgs
		if err := cfg.forkChoice.DumpBeaconStateOnDisk(headState); err != nil {
			return fmt.Errorf("failed to dump beacon state on disk: %w", err)
		}

		// Shuffle validator set for the next epoch
		preCacheNextShuffledValidatorSet(logger, cfg, headState)
		return nil
	}); err != nil {
		return err
	}
	saveFinalizedStateOnDiskIfNeeded(cfg.forkChoice, cfg.beaconCfg, cfg.dirs, headSlot, &cfg.savedFinalizedRoot)
	return nil
}

// installHeadState publishes the head state. From Gloas it installs under the execution head lock and returns
// errHeadSuperseded when the lock is held or the fork choice head is no longer headRoot. It does not wait for the
// lock because the caller holds the indices write transaction; the rerun of a superseded pass installs the head.
func installHeadState(cfg *Cfg, headState *state.CachingBeaconState, headSlot uint64, headRoot common.Hash) error {
	if cfg.beaconCfg.GetCurrentStateVersion(headSlot/cfg.beaconCfg.SlotsPerEpoch) < clparams.GloasVersion {
		return cfg.syncedData.OnOwnedHeadStateWithBlockRoot(headState, headRoot)
	}
	unlock, ok := cfg.forkChoice.TryLockExecutionHead()
	if !ok {
		return errHeadSuperseded
	}
	defer unlock()
	current, _, err := cfg.forkChoice.GetHeadNode()
	if err != nil {
		return err
	}
	if current.Root != headRoot {
		return errHeadSuperseded
	}
	return cfg.syncedData.OnOwnedHeadStateWithBlockRoot(headState, headRoot)
}

// gloasHeadStatePublished reports whether the synced head state is already the state of this Gloas head. A payload
// envelope does not change the beacon state, so that state stays valid when the head's payload status changes.
func gloasHeadStatePublished(cfg *Cfg, headSlot uint64, headRoot common.Hash) bool {
	if cfg.beaconCfg.GetCurrentStateVersion(headSlot/cfg.beaconCfg.SlotsPerEpoch) < clparams.GloasVersion {
		return false
	}
	root, slot, ok := cfg.syncedData.StateHead()
	return ok && root == headRoot && slot == headSlot
}

// doForkchoiceRoutine performs the fork choice routine by computing the new fork choice, updating the canonical chain in the database,
func doForkchoiceRoutine(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
	cfg.forkChoiceWaitingForIndices = false
	cfg.forkChoiceSuperseded = false
	cfg.forkChoiceBlockAccepted = cfg.emitter.BlockAccepted()
	head, headSlot, err := selectForkChoiceHead(cfg)
	if err != nil {
		if cfg.safeUpdatePending {
			if waitErr := common.Sleep(ctx, sleepForSlotRewakeInterval); waitErr != nil {
				return waitErr
			}
		}
		return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
	}
	selectedAt := time.Now()
	if age := selectedAt.Sub(cfg.ethClock.GetSlotTime(headSlot)); age >= 0 {
		monitor.ForkChoiceSelectedHeadAge.Observe(age.Seconds())
	}
	headRoot := head.Root
	waitNotified := func() error { return nil }
	if publishHeadBeforeExecution(cfg.beaconCfg, cfg.forkChoice, headRoot, headSlot) {
		done := make(chan error, 1)
		go func() {
			_, err := notifyServicesOfHead(ctx, logger, cfg, head, headSlot, selectedAt)
			done <- err
		}()
		waitNotified = sync.OnceValue(func() error { return <-done })
		defer func() { _ = waitNotified() }()
	} else if head, err = notifyServicesOfHead(ctx, logger, cfg, head, headSlot, selectedAt); err != nil {
		if errors.Is(err, errHeadSuperseded) {
			cfg.forkChoiceSuperseded = true
			return nil
		}
		return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
	}

	// A head that only extends the committed chain needs no chain_reorg first, so its event need not wait for the database.
	// Only a gossip block takes this path, after its block event is out, and subscribers must not hold another head.
	if header, ok := cfg.forkChoice.GetHeader(headRoot); ok && cfg.committedRoot != (common.Hash{}) && header.ParentRoot == cfg.committedRoot &&
		(cfg.publishedHead == cfg.committedRoot || cfg.publishedHead == headRoot) &&
		headRoot == cfg.emitter.LastAcceptedBlock() && headRoot == cfg.emitter.State().LastSentBlock() {
		if emitHeadEventBeforeStateCopy(cfg.beaconCfg, cfg.forkChoice, cfg.emitter, headSlot, headRoot) {
			cfg.publishedHead = headRoot
		}
	}

	cfg.forkChoiceIndicesChanged = cfg.emitter.BlockIndicesChanged()
	tx, err := cfg.indiciesDB.BeginRw(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()
	forkSlot, reorged, err := updateCanonicalChainInTheDatabase(tx, headSlot, head, cfg)
	if err != nil {
		if errors.Is(err, errBlockIndicesPending) {
			cfg.forkChoiceWaitingForIndices = true
			logger.Debug("[Caplin] waiting to publish fork choice", "err", err)
			// The block write this pass waits for needs the write transaction.
			tx.Rollback()
			if err := waitNotified(); err != nil {
				return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
			}
			return nil
		}
		return fmt.Errorf("failed to update canonical chain in the database: %w", err)
	}

	// Any reorg event, and possibly the head event, are already out, so a superseded pass still commits and the next pass moves past it.
	if err := postForkchoiceOperations(tx, logger, cfg, headSlot, headRoot); err != nil {
		if !errors.Is(err, errHeadSuperseded) {
			return fmt.Errorf("failed to post forkchoice operations: %w", err)
		}
		cfg.forkChoiceSuperseded = true
	}

	alloc, sys := dbg.MemUsage()
	logger.Debug("Imported chain segment",
		"hash", headRoot, "slot", headSlot,
		"alloc", common.ByteCount(alloc),
		"sys", common.ByteCount(sys))

	notifyErr := waitNotified()
	if err := tx.Commit(); err != nil {
		return err
	}
	cfg.committedRoot = headRoot
	cfg.committedExecutionHead = cfg.sleepForSlotLastWake.executionHead
	// The das worker walks the canonical chain, so it must be asked after the commit.
	if reorged {
		requestCustodyBackfill(cfg, forkSlot, headSlot)
	}
	if notifyErr != nil {
		return fmt.Errorf("failed to compute and notify services of new fork choice: %w", notifyErr)
	}
	return nil
}

// publishHeadBeforeExecution reports whether the head can be served while the execution layer applies it: only when
// newPayload already returned VALID for its payload, so the update just moves the execution head. A head imported
// without newPayload, or not yet validated, waits for the update, which is then its first execution check.
func publishHeadBeforeExecution(beaconCfg *clparams.BeaconChainConfig, store forkchoice.ForkChoiceStorageReader, headRoot common.Hash, headSlot uint64) bool {
	if beaconCfg.GetCurrentStateVersion(headSlot/beaconCfg.SlotsPerEpoch) >= clparams.GloasVersion {
		return false
	}
	status, ok := store.GetRecentExecutionPayloadStatusByRoot(headRoot)
	return ok && status == execution_client.PayloadStatusValidated
}

// we need to generate only one goroutine for pre-caching shuffled set
var workingPreCacheNextShuffledValidatorSet atomic.Bool

func preCacheNextShuffledValidatorSet(logger log.Logger, cfg *Cfg, b *state.CachingBeaconState) {
	if cfg.beaconCfg.MaxSeedLookahead == 0 || !workingPreCacheNextShuffledValidatorSet.CompareAndSwap(false, true) {
		return
	}
	currentEpoch := state.Epoch(b)
	beaconConfig := cfg.beaconCfg

	// Pre-cache shuffled sets for epochs: current-2, current-1, current, and next
	epochsToCache := []uint64{currentEpoch + 1}
	switch {
	case currentEpoch >= 2:
		epochsToCache = append(epochsToCache, currentEpoch-2, currentEpoch-1, currentEpoch)
	case currentEpoch >= 1:
		epochsToCache = append(epochsToCache, currentEpoch-1, currentEpoch)
	default:
		epochsToCache = append(epochsToCache, currentEpoch)
	}

	var inputs []shuffleInput
	for _, epoch := range epochsToCache {
		if in, ok := shuffleInputForEpoch(logger, beaconConfig, b, epoch); ok {
			inputs = append(inputs, in)
		}
	}
	if len(inputs) == 0 {
		workingPreCacheNextShuffledValidatorSet.Store(false)
		return
	}
	go func() {
		defer workingPreCacheNextShuffledValidatorSet.Store(false)
		for _, in := range inputs {
			preCacheShuffledSet(in)
		}
	}()
}

type shuffleInput struct {
	beaconConfig *clparams.BeaconChainConfig
	epoch        uint64
	blockRoot    common.Hash
	indicies     []uint32
	mix          common.Hash
}

func shuffleInputForEpoch(logger log.Logger, beaconConfig *clparams.BeaconChainConfig, b *state.CachingBeaconState, epoch uint64) (shuffleInput, bool) {
	// Check if any action is needed
	refSlot := ((epoch - 1) * b.BeaconConfig().SlotsPerEpoch) - 1
	if epoch == 0 || refSlot >= b.Slot() {
		return shuffleInput{}, false
	}
	// Get the block root at the last slot before the previous epoch
	blockRootAtBegginingPrevEpoch, err := b.GetBlockRootAtSlot(refSlot)
	if err != nil {
		logger.Warn("failed to get block root at slot for pre-caching shuffled set", "err", err)
		return shuffleInput{}, false
	}

	stateRoot := b.StateRoots().Get(int(refSlot % beaconConfig.SlotsPerHistoricalRoot))

	// Pre-cache active validators if not already cached
	preCacheActiveValidatorsForEpoch(b, epoch, blockRootAtBegginingPrevEpoch, stateRoot)
	if beaconConfig.MinSeedLookahead == 0 {
		return shuffleInput{}, false
	}

	// Skip if the shuffled set is already pre-cached
	if _, ok := caches.ShuffledIndiciesCacheGlobal.Get(epoch, blockRootAtBegginingPrevEpoch); ok {
		return shuffleInput{}, false
	}
	if stateRoot != (common.Hash{}) {
		if shuffledIndicies, ok := caches.LookaheadShuffledIndiciesCacheGlobal.Get(epoch, stateRoot); ok {
			caches.ShuffledIndiciesCacheGlobal.Put(epoch, blockRootAtBegginingPrevEpoch, shuffledIndicies)
			return shuffleInput{}, false
		}
	}

	mixPosition := (epoch + beaconConfig.EpochsPerHistoricalVector - beaconConfig.MinSeedLookahead - 1) %
		beaconConfig.EpochsPerHistoricalVector
	return shuffleInput{
		beaconConfig: b.BeaconConfig(),
		epoch:        epoch,
		blockRoot:    blockRootAtBegginingPrevEpoch,
		indicies:     b.GetActiveValidatorsIndices(epoch),
		mix:          b.GetRandaoMix(int(mixPosition)),
	}, true
}

func preCacheShuffledSet(in shuffleInput) {
	shuffledIndicies := make([]uint32, len(in.indicies))
	start := time.Now()
	shuffledIndicies = shuffling.ComputeShuffledIndicies(in.beaconConfig, in.mix, shuffledIndicies, in.indicies, in.epoch*in.beaconConfig.SlotsPerEpoch)
	shuffling_metrics.ObserveComputeShuffledIndiciesTime(start)

	caches.ShuffledIndiciesCacheGlobal.Put(in.epoch, in.blockRoot, shuffledIndicies)
	log.Info("[CL] pre-cached shuffled set", "epoch", in.epoch, "len", len(shuffledIndicies), "mix", in.mix)
}

func preCacheActiveValidatorsForEpoch(b *state.CachingBeaconState, epoch uint64, blockRoot, stateRoot common.Hash) {
	if indicies, ok := caches.ActiveValidatorsCacheGlobal.Get(epoch, blockRoot); ok && len(indicies) > 0 {
		return
	}
	if stateRoot != (common.Hash{}) {
		if indicies, ok := caches.LookaheadActiveValidatorsCacheGlobal.Get(epoch, stateRoot); ok && len(indicies) > 0 {
			caches.ActiveValidatorsCacheGlobal.Put(epoch, blockRoot, indicies)
			return
		}
	}

	indicies := b.GetActiveValidatorsIndices(epoch)
	caches.ActiveValidatorsCacheGlobal.Put(epoch, blockRoot, indicies)
}
