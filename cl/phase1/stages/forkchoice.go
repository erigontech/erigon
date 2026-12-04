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

func notifyServicesOfHead(ctx context.Context, logger log.Logger, cfg *Cfg, head forkchoice.ForkChoiceNode, headSlot uint64) error {
	headRoot := head.Root
	headVersion := cfg.beaconCfg.GetCurrentStateVersion(headSlot / cfg.beaconCfg.SlotsPerEpoch)
	executionHead, ready := cfg.forkChoice.GetExecutionHead(head)
	if !ready {
		executionHead = cfg.forkChoice.GetEth1Hash(headRoot)
	}
	recordExecutionHead := true

	// Perform fork choice update if the engine is available
	if engine := cfg.forkChoice.Engine(); engine != nil {
		finalizedCheckpoint := cfg.forkChoice.FinalizedCheckpoint()
		justifiedCheckpoint := cfg.forkChoice.JustifiedCheckpoint()
		// The execution layer stores the finalized hash durably and will not
		// reorg below it, so the triple sent here is the only record of what
		// this node claimed was final.
		finalizedExecutionHash := cfg.forkChoice.GetFinalizedExecutionHash(finalizedCheckpoint.Root)
		safeExecutionHash := cfg.forkChoice.GetFinalizedExecutionHash(justifiedCheckpoint.Root)
		logger.Debug("Caplin is sending forkchoice",
			"head", executionHead, "safe", safeExecutionHash, "finalized", finalizedExecutionHash,
			"headSlot", headSlot, "finalizedEpoch", finalizedCheckpoint.Epoch)

		if _, err := engine.ForkChoiceUpdate(
			ctx,
			finalizedExecutionHash,
			safeExecutionHash,
			executionHead, nil, headVersion,
		); err != nil {
			switch {
			case errors.Is(err, execution_client.ErrForkChoiceUpdateTimeout):
				// A forkchoice update that ran out of time is not a rejection, and sync has no payload
				// to lose by carrying on: the next head will send another one.
				logger.Debug("[Caplin] forkchoice update timed out", "head", headRoot)
			case errors.Is(err, execution_client.ErrForkChoiceUpdateBusy):
				logger.Debug("[Caplin] forkchoice update was not started", "head", headRoot)
				recordExecutionHead = false
			default:
				return fmt.Errorf("failed to run forkchoice: %w", err)
			}
		}
	}
	if recordExecutionHead {
		cfg.executionHead = executionHead
	}
	// The stage's payload decision may differ from the poll that woke it.
	// Keep the wake's throttle key current without changing its timestamp.
	cfg.sleepForSlotLastWake.executionHead = executionHead

	// Set the status in the RPC
	if err2 := cfg.rpc.SetStatus(
		cfg.forkChoice.FinalizedCheckpoint().Root,
		cfg.forkChoice.FinalizedCheckpoint().Epoch,
		headRoot, headSlot,
	); err2 != nil {
		logger.Warn("Could not set status", "err", err2)
	}
	return nil
}

// updateCanonicalChainInTheDatabase marks the chain from headRoot back to a canonical
// block or the trusted anchor as canonical, once the required block indices are available.
func updateCanonicalChainInTheDatabase(tx kv.RwTx, headSlot uint64, headRoot common.Hash, cfg *Cfg) (forkSlot uint64, reorged bool, err error) {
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
	if reorged {
		log.Debug("cl reorg", "new_head_slot", headSlot, "fork_slot", currentSlot, "old_head", oldHeadRoot, "new_canonical", headRoot)
		oldStateRoot, err := beacon_indicies.ReadStateRootByBlockRoot(tx, oldHeadRoot)
		if err != nil {
			log.Warn("failed to read state root by block root", "err", err, "block_root", oldHeadRoot)
			return currentSlot, true, nil
		}
		newStateRoot, err := beacon_indicies.ReadStateRootByBlockRoot(tx, headRoot)
		if err != nil {
			log.Warn("failed to read state root by block root", "err", err, "block_root", headRoot)
			return currentSlot, true, nil
		}
		reorgDepth := uint64(0)
		if oldHeadSlot > currentSlot {
			reorgDepth = oldHeadSlot - currentSlot
		}
		executionOptimistic := false
		if cfg.forkChoice != nil {
			executionOptimistic = cfg.forkChoice.IsRootOptimistic(headRoot)
		}
		reorgEvent := &beaconevents.ChainReorgData{
			Slot:                headSlot,
			Depth:               reorgDepth,
			OldHeadBlock:        oldHeadRoot,
			NewHeadBlock:        headRoot,
			OldHeadState:        oldStateRoot,
			NewHeadState:        newStateRoot,
			Epoch:               headSlot / cfg.beaconCfg.SlotsPerEpoch,
			ExecutionOptimistic: executionOptimistic,
		}
		cfg.emitter.State().SendChainReorg(reorgEvent)
	}

	return currentSlot, reorged, nil
}

func currentHeadSnapshot(store forkchoice.ForkChoiceStorageReader, isGloas bool) func() (common.Hash, uint64, string, bool, error) {
	return func() (common.Hash, uint64, string, bool, error) {
		head, slot, err := store.GetHeadNode()
		return head.Root, slot, headPayloadStatus(head, isGloas), store.IsRootOptimistic(head.Root), err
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
	return head, true, store.IsRootOptimistic(headRoot), nil
}

func headPayloadStatus(head forkchoice.ForkChoiceNode, isGloas bool) string {
	if isGloas {
		return beaconevents.PayloadStatusName(head.PayloadStatus)
	}
	return "full"
}

// emitHeadEvent emits the head event with the given head slot, head root, and head state.
func emitHeadEvent(beaconCfg *clparams.BeaconChainConfig, store forkchoice.ForkChoiceStorageReader, emitter *beaconevents.EventEmitter, headSlot uint64, headRoot common.Hash, headState *state.CachingBeaconState) error {
	stateRoot := headState.PeekPreviousStateRoot()
	if stateRoot == (common.Hash{}) {
		var err error
		if stateRoot, err = headState.HashSSZ(); err != nil {
			return fmt.Errorf("failed to hash ssz: %w", err)
		}
	}
	head, current, executionOptimistic, err := headEventSnapshot(store, headSlot, headRoot)
	if err != nil || !current {
		return err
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
		return err
	}
	_, err = emitHeadEventsIfCurrent(emitter, headEvent, headSlot, headRoot, stateRoot, currentHeadSnapshot(store, isGloas))
	return err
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

func emitNextPaylodAttributesEvent(ctx context.Context, cfg *Cfg, headSlot uint64, headRoot common.Hash, s *state.CachingBeaconState) error {
	nextSlot := headSlot + 1
	epoch := cfg.ethClock.GetEpochAtSlot(nextSlot)
	version := cfg.beaconCfg.GetCurrentStateVersion(epoch)
	if version.AfterOrEqual(clparams.GloasVersion) {
		return startNextGloasBlock(ctx, cfg, headSlot, headRoot, s)
	}
	headPayloadHeader := s.LatestExecutionPayloadHeader().Copy()
	// Read the mix at the HEAD's epoch, not the next slot's. An epoch transition copies the current epoch's
	// mix into the next epoch's slot (process_randao_mixes_reset), and the head state has not run that
	// transition yet when nextSlot begins a new epoch — so the next epoch's entry still holds whatever it
	// last held, genesis on the first pass round the ring. The proposer advances its state through the
	// transition and therefore computes the copied value, so reading the next epoch's entry here disagrees
	// with the proposer on exactly the first slot of every epoch. Within an epoch the two are identical.
	randaoMix := s.GetRandaoMixes(cfg.ethClock.GetEpochAtSlot(headSlot))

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
		Timestamp:  hexutil.Uint64(state.ComputeTimestampAtSlot(s, nextSlot)),
		PrevRandao: randaoMix,
		// The chain's fee recipient, which every client reads from the same config — so the block
		// a follower opens has the same coinbase as the one the proposer builds. Zero when the
		// chain does not configure one, which is the pre-existing behaviour (fees to address(0)).
		SuggestedFeeRecipient: cfg.caplinConfig.SuggestedFeeRecipient,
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

	// Deliver the SAME next-slot attributes to the execution layer AHEAD of block production, so a DAG-L2
	// based rollup can open the block and start executing it (header + block-start system tx) under them
	// instead of waiting for the build trigger. Runs per slot on EVERY client (this routine is not the
	// proposer path). No-op on execution clients that don't support it (the wire engine API). The parent
	// (head) execution hash is the head payload header's block hash.
	// The coinbase comes from chain config (CaplinConfig.SuggestedFeeRecipient), so every client
	// opens the block under the same one. STILL TO COME: per-proposer recipients, which need an L2
	// registration contract keyed by proposerIndex (GetBeaconProposerIndexForSlot) and read from
	// STATE — a follower cannot be told the proposer's local registration, it has to be able to
	// derive it.
	if cfg.executionClient != nil {
		if err := cfg.executionClient.NewPayloadAttrs(ctx, headPayloadHeader.BlockHash, &payloadAttributes); err != nil {
			// RETURNED, not just logged: the caller records the head as emitted only on success, so a
			// failed delivery is retried on the next pass. This is an in-process synchronous call — it
			// cannot be dropped by a queue — but swallowing the error here used to rely on the caller
			// re-emitting every loop pass, and that unconditional re-emission is exactly what orphaned
			// sealed blocks. Keeping the retry narrow keeps both properties.
			log.Warn("failed to deliver payload attributes to execution", "err", err)
			return fmt.Errorf("%w: %w", errAttrsDelivery, err)
		}
	}
	return nil
}

// startNextGloasBlock hands the execution layer the next block's start on the head bid's block hash, ahead of its envelope;
// withdrawals are left to the proposal, since they depend on whether that envelope is applied.
func startNextGloasBlock(ctx context.Context, cfg *Cfg, headSlot uint64, headRoot common.Hash, s *state.CachingBeaconState) error {
	if cfg.executionClient == nil {
		return nil
	}
	parent, attrs := gloasStartAttrs(cfg, headSlot, headRoot, s)
	return deliverStart(ctx, cfg, parent, attrs)
}

func gloasStartAttrs(cfg *Cfg, headSlot uint64, headRoot common.Hash, s *state.CachingBeaconState) (common.Hash, *engine_types.PayloadAttributes) {
	parent := s.LatestExecutionPayloadHeader().BlockHash
	if s.Version().AfterOrEqual(clparams.GloasVersion) {
		parent = s.GetLatestExecutionPayloadBid().BlockHash
	}
	nextSlot := headSlot + 1
	slotNumber := hexutil.Uint64(nextSlot)
	return parent, &engine_types.PayloadAttributes{
		Timestamp:             hexutil.Uint64(state.ComputeTimestampAtSlot(s, nextSlot)),
		PrevRandao:            s.GetRandaoMixes(cfg.ethClock.GetEpochAtSlot(headSlot)),
		SuggestedFeeRecipient: cfg.caplinConfig.SuggestedFeeRecipient,
		ParentBeaconBlockRoot: &headRoot,
		SlotNumber:            &slotNumber,
	}
}

func deliverStart(ctx context.Context, cfg *Cfg, parent common.Hash, attrs *engine_types.PayloadAttributes) error {
	if err := cfg.executionClient.NewPayloadAttrs(ctx, parent, attrs); err != nil {
		log.Warn("failed to deliver payload attributes to execution", "err", err)
		return fmt.Errorf("%w: %w", errAttrsDelivery, err)
	}
	return nil
}

// errAttrsDelivery marks a failure to hand the next block's payload attributes to the execution layer,
// as opposed to a failure to COMPUTE them. The two want opposite handling, so they must be told apart.
//
// An IN-PROCESS execution client is a direct function call: it cannot fail for transport reasons, so a
// failure means the EL did not open the block and the chain cannot proceed — fatal, surface it. A REMOTE
// CL only ever sees transport failures (and the wire engine API has no method for this at all, so its
// NewPayloadAttrs is a no-op), which are retried by simply not recording the head as emitted.
var errAttrsDelivery = errors.New("payload attributes delivery to execution")

// isInProcessExecution reports whether the execution layer is this same process. Only then is a delivery
// failure fatal rather than retryable.
func isInProcessExecution(cfg *Cfg) bool {
	_, direct := cfg.executionClient.(*execution_client.ExecutionClientDirect)
	return direct
}

// SaveFinalizedStateOnShutdown persists the finalized state on a graceful stop, so a warm restart resumes from it and replays the blocks above it.
func SaveFinalizedStateOnShutdown(cfg *Cfg) error {
	if cfg == nil || cfg.forkChoice == nil {
		return nil
	}
	st, err := cfg.forkChoice.GetStateAtBlockRoot(cfg.forkChoice.FinalizedCheckpoint().Root)
	if err != nil || st == nil {
		return err
	}
	return writeFinalizedStateFile(cfg.dirs, st)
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
// save cadence and skips a finalized root that is already saved. Fetching the finalized state is
// best-effort: a miss or error is non-fatal and leaves savedRoot unchanged, so the next save on the
// cadence retries.
func saveFinalizedStateOnDiskIfNeeded(fc forkchoice.ForkChoiceStorageReader, beaconCfg *clparams.BeaconChainConfig, dirs datadir.Dirs, headSlot uint64, savedRoot *common.Hash) error {
	epochFrequency := uint64(5)
	if headSlot%(beaconCfg.SlotsPerEpoch*epochFrequency) != 0 {
		return nil
	}
	finalizedRoot := fc.FinalizedCheckpoint().Root
	if finalizedRoot == *savedRoot {
		return nil
	}
	st, err := fc.GetStateAtBlockRoot(finalizedRoot)
	if err != nil {
		log.Debug("[Caplin] could not fetch finalized state to persist (non-fatal)", "err", err)
		return nil
	}
	if st == nil {
		return nil
	}
	if err := writeFinalizedStateFile(dirs, st); err != nil {
		return err
	}
	*savedRoot = finalizedRoot
	return nil
}

// postForkchoiceOperations performs the post fork choice operations such as updating the head state, producing and caching attestation data,
// these sets of operations can take as long as they need to run, as by-now we are already synced.
func postForkchoiceOperations(ctx context.Context, tx kv.RwTx, logger log.Logger, cfg *Cfg, headSlot uint64, headRoot common.Hash) error {
	headEventEmitted := emitHeadEventBeforeStateCopy(cfg.beaconCfg, cfg.forkChoice, cfg.emitter, headSlot, headRoot)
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
			if err := emitHeadEvent(cfg.beaconCfg, cfg.forkChoice, cfg.emitter, headSlot, headRoot, headState); err != nil {
				logger.Warn("failed to emit head event", "err", err)
			}
		}
		if err := announceProposalLookahead(ctx, cfg, headSlot, headState); err != nil {
			logger.Warn("proposal lookahead not delivered, will retry", "headSlot", headSlot, "err", err)
		}

		if cfg.lastAttrsHeadRoot != headRoot {
			if err := recordAttrsDelivery(logger, cfg, headSlot, headRoot, emitNextPaylodAttributesEvent(ctx, cfg, headSlot, headRoot, headState)); err != nil {
				return err
			}
		}

		if _, err = cfg.attestationDataProducer.ProduceAndCacheAttestationData(headState, headRoot, headState.Slot()); err != nil {
			logger.Warn("failed to produce and cache attestation data", "err", err)
		}
	} else {
		if cfg.lastAttrsHeadRoot != headRoot {
			if err := recordAttrsDelivery(logger, cfg, headSlot, headRoot, startNextGloasBlockFromPublishedHead(ctx, cfg, headSlot, headRoot)); err != nil {
				return err
			}
		}
		if _, cached := cfg.attestationDataProducer.CachedAttestationData(headRoot, headSlot); !cached {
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
	}
	start := time.Now()
	cfg.forkChoice.SetSynced(true) // Now we are synced
	if headState != nil {
		// Update the head state with the new head state
		if err := cfg.syncedData.OnOwnedHeadStateWithBlockRoot(headState, headRoot); err != nil {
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
	if err := saveFinalizedStateOnDiskIfNeeded(cfg.forkChoice, cfg.beaconCfg, cfg.dirs, headSlot, &cfg.savedFinalizedRoot); err != nil {
		return fmt.Errorf("failed to save finalized state on disk: %w", err)
	}
	return nil
}

// recordAttrsDelivery marks headRoot's start as delivered, or reports a failed in-process delivery as fatal.
func recordAttrsDelivery(logger log.Logger, cfg *Cfg, headSlot uint64, headRoot common.Hash, err error) error {
	switch {
	case err == nil:
		cfg.lastAttrsHeadRoot = headRoot
	case errors.Is(err, errAttrsDelivery) && isInProcessExecution(cfg):
		return fmt.Errorf("in-process %w", err)
	default:
		logger.Warn("payload attributes not emitted for this head, will retry", "headSlot", headSlot, "err", err)
	}
	return nil
}

// startNextGloasBlockFromPublishedHead delivers the next block's start from the head state another writer already published.
func startNextGloasBlockFromPublishedHead(ctx context.Context, cfg *Cfg, headSlot uint64, headRoot common.Hash) error {
	if cfg.executionClient == nil {
		return nil
	}
	var parent common.Hash
	var attrs *engine_types.PayloadAttributes
	if err := cfg.syncedData.ViewHeadStateWithIdentity(func(s *state.CachingBeaconState, root common.Hash, slot uint64) error {
		if root == headRoot && slot == headSlot {
			parent, attrs = gloasStartAttrs(cfg, headSlot, headRoot, s)
		}
		return nil
	}); err != nil {
		return err
	}
	if attrs == nil {
		return fmt.Errorf("published head moved off %x at slot %d", headRoot, headSlot)
	}
	return deliverStart(ctx, cfg, parent, attrs)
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
	head, headSlot, err := selectForkChoiceHead(cfg)
	if err != nil {
		return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
	}
	headRoot := head.Root
	waitNotified := func() error { return nil }
	if publishHeadBeforeExecution(cfg.beaconCfg, cfg.forkChoice, headRoot, headSlot) {
		done := make(chan error, 1)
		go func() { done <- notifyServicesOfHead(ctx, logger, cfg, head, headSlot) }()
		waitNotified = sync.OnceValue(func() error { return <-done })
		defer func() { _ = waitNotified() }()
	} else if err := notifyServicesOfHead(ctx, logger, cfg, head, headSlot); err != nil {
		return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
	}

	cfg.forkChoiceIndicesChanged = cfg.emitter.BlockIndicesChanged()
	tx, err := cfg.indiciesDB.BeginRw(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()
	forkSlot, reorged, err := updateCanonicalChainInTheDatabase(tx, headSlot, headRoot, cfg)
	if err != nil {
		if errors.Is(err, errBlockIndicesPending) {
			cfg.forkChoiceWaitingForIndices = true
			logger.Debug("[Caplin] waiting to publish fork choice", "err", err)
			if err := waitNotified(); err != nil {
				return fmt.Errorf("failed to compute and notify services of new fork choice: %w", err)
			}
			return nil
		}
		return fmt.Errorf("failed to update canonical chain in the database: %w", err)
	}

	if err := postForkchoiceOperations(ctx, tx, logger, cfg, headSlot, headRoot); err != nil {
		return fmt.Errorf("failed to post forkchoice operations: %w", err)
	}

	var m runtime.MemStats
	dbg.ReadMemStats(&m)
	logger.Debug("Imported chain segment",
		"hash", headRoot, "slot", headSlot,
		"alloc", common.ByteCount(m.Alloc),
		"sys", common.ByteCount(m.Sys))

	notifyErr := waitNotified()
	if err := tx.Commit(); err != nil {
		return err
	}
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
	if workingPreCacheNextShuffledValidatorSet.Load() {
		return
	}
	workingPreCacheNextShuffledValidatorSet.Store(true)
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
	indicies     []uint64
	mix          common.Hash
}

func shuffleInputForEpoch(logger log.Logger, beaconConfig *clparams.BeaconChainConfig, b *state.CachingBeaconState, epoch uint64) (shuffleInput, bool) {
	// Check if any action is needed
	refSlot := ((epoch - 1) * b.BeaconConfig().SlotsPerEpoch) - 1
	if epoch == 0 || refSlot >= b.Slot() {
		return shuffleInput{}, false
	}
	// Get the block root at the beginning of the previous epoch
	blockRootAtBegginingPrevEpoch, err := b.GetBlockRootAtSlot(refSlot)
	if err != nil {
		logger.Warn("failed to get block root at slot for pre-caching shuffled set", "err", err)
		return shuffleInput{}, false
	}

	// Pre-cache active validators if not already cached
	preCacheActiveValidatorsForEpoch(b, epoch, blockRootAtBegginingPrevEpoch)

	// Skip if the shuffled set is already pre-cached
	if _, ok := caches.ShuffledIndiciesCacheGlobal.Get(epoch, blockRootAtBegginingPrevEpoch); ok {
		return shuffleInput{}, false
	}
	stateRoot := b.StateRoots().Get(int(refSlot % beaconConfig.SlotsPerHistoricalRoot))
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
	shuffledIndicies := make([]uint64, len(in.indicies))
	start := time.Now()
	shuffledIndicies = shuffling.ComputeShuffledIndicies(in.beaconConfig, in.mix, shuffledIndicies, in.indicies, in.epoch*in.beaconConfig.SlotsPerEpoch)
	shuffling_metrics.ObserveComputeShuffledIndiciesTime(start)

	caches.ShuffledIndiciesCacheGlobal.Put(in.epoch, in.blockRoot, shuffledIndicies)
	log.Info("[CL] pre-cached shuffled set", "epoch", in.epoch, "len", len(shuffledIndicies), "mix", in.mix)
}

func preCacheActiveValidatorsForEpoch(b *state.CachingBeaconState, epoch uint64, blockRoot common.Hash) {
	if indicies, ok := caches.ActiveValidatorsCacheGlobal.Get(epoch, blockRoot); ok && len(indicies) > 0 {
		return
	}

	indicies := b.GetActiveValidatorsIndices(epoch)
	caches.ActiveValidatorsCacheGlobal.Put(epoch, blockRoot, indicies)
}
