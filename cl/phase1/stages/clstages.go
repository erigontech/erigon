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

package stages

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clstages"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/execution_client/block_collector"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

type Cfg struct {
	sidecarWake                  chan struct{}
	rpc                          *rpc.BeaconRpcP2P
	ethClock                     eth_clock.EthereumClock
	beaconCfg                    *clparams.BeaconChainConfig
	executionClient              execution_client.ExecutionEngine
	state                        *state.CachingBeaconState
	forkChoice                   *forkchoice.ForkChoiceStore
	indiciesDB                   kv.RwDB
	dirs                         datadir.Dirs
	blockReader                  freezeblocks.BeaconSnapshotReader
	antiquary                    *antiquary.Antiquary
	syncedData                   synced_data.SyncedData
	emitter                      *beaconevents.EventEmitter
	blockCollector               block_collector.BlockCollector
	sn                           *freezeblocks.CaplinSnapshots
	blobStore                    blob_storage.BlobStorage
	peerDas                      das.PeerDas
	blobDownloader               *network2.BlobHistoryDownloader
	attestationDataProducer      attestation_producer.AttestationDataProducer
	caplinConfig                 clparams.CaplinConfig
	hasDownloaded                bool
	forwardSyncTipRoot           common.Hash
	forwardSyncTipSlot           uint64
	savedFinalizedRoot           common.Hash
	gloasPayloadRetryOffset      atomic.Uint32
	gloasEnvelopeRecoveryCursor  common.Hash
	gloasEnvelopeRecoveryHead    common.Hash
	gloasEnvelopeRecoveryPending []common.Hash
	gloasEnvelopeRecoveryReplace int
	gloasEnvelopeRecoveryBusy    atomic.Bool
	gloasHeadEnvelopeRequestMu   sync.Mutex
	gloasHeadEnvelopeRequestID   uint64
	gloasHeadEnvelopeRequests    map[common.Hash]uint64
	gloasHeadEnvelopeRequestHead common.Hash
	gloasPayloadValidator        gloasPayloadValidator
	gloasVerificationCursor      common.Hash
	gloasVerificationHead        common.Hash
	gloasSkippedValidation       map[common.Hash]skippedValidation // roots the EL answered NotValidated below its validation depth
	gloasSkippedAnchorValidation skippedAnchorValidation
	gloasHeldAnchor              heldAnchorEnvelope
	sleepForSlotLastWake         sleepForSlotWake
	sleepForSlotHeadChanged      bool
	safeUpdatePending            bool
	lastFailedForkChoice         forkChoiceUpdate
	forkChoiceRetryAt            time.Time
	forkChoiceRerunAt            time.Time
	committedRoot                common.Hash
	committedExecutionHead       common.Hash
	forkChoiceWaitingForIndices  bool
	forkChoiceSuperseded         bool
	forkChoiceIndicesChanged     <-chan struct{}
	chainTipRejections           *chainTipRejections
	ancestorLookupFailedSlot     uint64
	chainTipGap                  *chainTipGap
	chainTipGapPartPending       bool // ForkChoice selected the next ForwardSync run as a part of chainTipGap
	chainTipGapRetrySlot         uint64
	chainTipGapPeerRetrySlot     map[string]uint64
	// chainTipResumeSlot is the slot after a capped window, so a run of skipped slots longer than one request is crossed.
	chainTipResumeSlot atomic.Uint64
	pendingTipFetch    *chainTipFetch
	pendingBlockWrite  *pendingBlockWrite
	blockSnapshotTipFn func() uint64
}

// SetBlockSnapshotTipFn wires the canonical block-tip provider for the
// history-download stage. Pass nil to fall back to the EL's FrozenBlocks.
func (cfg *Cfg) SetBlockSnapshotTipFn(fn func() uint64) {
	cfg.blockSnapshotTipFn = fn
}

type pendingBlockWrite struct {
	block            *cltypes.SignedBeaconBlock
	collectExecution bool
}

type Args struct {
	peers uint64

	targetEpoch, seenEpoch uint64
	targetSlot, seenSlot   uint64

	hasDownloaded bool
	// headUnpublished is set while the fork choice head differs from the head the beacon API serves.
	headUnpublished bool
	// atForwardSyncTip is set for less than an epoch after ForwardSync imported a Gloas tip without a successor, while no newer block is seen.
	atForwardSyncTip bool
}

func ClStagesCfg(
	ctx context.Context,
	rpc *rpc.BeaconRpcP2P,
	antiquary *antiquary.Antiquary,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	state *state.CachingBeaconState,
	executionClient execution_client.ExecutionEngine,
	forkChoice *forkchoice.ForkChoiceStore,
	indiciesDB kv.RwDB,
	sn *freezeblocks.CaplinSnapshots,
	blockReader freezeblocks.BeaconSnapshotReader,
	dirs datadir.Dirs,
	caplinConfig clparams.CaplinConfig,
	syncedData *synced_data.SyncedDataManager,
	emitters *beaconevents.EventEmitter,
	blobStore blob_storage.BlobStorage,
	attestationDataProducer attestation_producer.AttestationDataProducer,
	peerDas das.PeerDas,
) *Cfg {
	blobDownloader := network2.NewBlobHistoryDownloader(
		ctx,
		beaconCfg,
		ethClock,
		rpc,
		indiciesDB,
		blobStore,
		blockReader,
		sn,
		forkChoice,
		forkChoice,
		caplinConfig.Retention.Sidecars.Archive,
		caplinConfig.Retention.Sidecars.Slot,
		caplinConfig.ImmediateBlobsBackfilling || caplinConfig.Retention.Sidecars.Distance > 0,
		log.Root(),
	)
	if len(caplinConfig.BlobsBackfillEndpoints) > 0 {
		blobDownloader.SetBlobEndpoints(caplinConfig.BlobsBackfillEndpoints, caplinConfig.BlobsBackfillEndpointWorkers)
	}

	return &Cfg{
		rpc:                     rpc,
		antiquary:               antiquary,
		ethClock:                ethClock,
		caplinConfig:            caplinConfig,
		beaconCfg:               beaconCfg,
		state:                   state,
		executionClient:         executionClient,
		forkChoice:              forkChoice,
		dirs:                    dirs,
		indiciesDB:              indiciesDB,
		sn:                      sn,
		blockReader:             blockReader,
		peerDas:                 peerDas,
		blobDownloader:          blobDownloader,
		syncedData:              syncedData,
		emitter:                 emitters,
		blobStore:               blobStore,
		blockCollector:          block_collector.NewPersistentBlockCollector(ctx, log.Root(), executionClient, beaconCfg, dirs.CaplinHistory),
		gloasPayloadValidator:   forkChoice,
		attestationDataProducer: attestationDataProducer,
		chainTipRejections:      newChainTipRejections(chainTipRejectionLogInterval, nil),
	}
}

// Close releases what this Cfg owns for one Caplin runtime invocation: today the
// persistent block collector's MDBX env. It must complete synchronously, because
// a restart opens the next env as soon as the previous goroutine returns.
// Idempotent.
func (cfg *Cfg) Close() error {
	if cfg == nil || cfg.blockCollector == nil {
		return nil
	}
	return cfg.blockCollector.Close()
}

type StageName = string

const (
	ForwardSync              StageName = "ForwardSync"
	ChainTipSync             StageName = "ChainTipSync"
	ForkChoice               StageName = "ForkChoice"
	CleanupAndPruning        StageName = "CleanupAndPruning"
	SleepForSlot             StageName = "SleepForSlot"
	WaitForPeers             StageName = "WaitForPeers"
	DownloadHistoricalBlocks StageName = "DownloadHistoricalBlocks"
)

func MetaCatchingUp(args Args) StageName {
	if !args.hasDownloaded {
		return DownloadHistoricalBlocks
	}
	if args.atForwardSyncTip {
		return ""
	}
	// ForwardSync can work without peers via the beacon API HTTP fallback,
	// so allow it even when peers == 0.
	if args.seenEpoch < args.targetEpoch {
		return ForwardSync
	}
	// ChainTipSync relies on gossip for real-time updates, skip it without peers.
	if args.peers == 0 {
		return ""
	}
	if args.seenSlot < args.targetSlot {
		return ChainTipSync
	}

	return ""
}

// catchUpPublishingHead is MetaCatchingUp for the stages that import blocks or see the head move with the clock. Before
// going back to ChainTipSync, which can wait a slot or longer for the next block, it publishes the fork choice head:
// validators attest to and propose on the served head.
func catchUpPublishingHead(args Args) StageName {
	next := MetaCatchingUp(args)
	if next == ChainTipSync && args.headUnpublished {
		return ForkChoice
	}
	return next
}

func processBlock(ctx context.Context, cfg *Cfg, block *cltypes.SignedBeaconBlock, newPayload bool) error {
	if err := retryPendingBlockWrite(ctx, cfg); err != nil {
		return err
	}
	blockRoot, err := block.Block.HashSSZ()
	if err != nil {
		return err
	}

	_, hasHeaderInFCU := cfg.forkChoice.GetHeader(blockRoot)
	if !hasHeaderInFCU {
		if err := cfg.forkChoice.OnBlock(ctx, block, newPayload, true, false); err != nil {
			return err
		}
		if _, accepted := cfg.forkChoice.GetHeader(blockRoot); !accepted {
			return nil
		}
	}

	// Block roots exclude signatures. Persist the copy accepted by fork choice.
	acceptedBlock, ok := cfg.forkChoice.GetBlock(blockRoot)
	if !ok {
		return nil
	}
	if err := persistAcceptedBlock(ctx, cfg, acceptedBlock); err != nil {
		// Fork choice advances before persistence. Keep the accepted block across stage
		// transitions and finish its write before importing more blocks or reporting success.
		cfg.pendingBlockWrite = &pendingBlockWrite{block: acceptedBlock}
		return err
	}
	return nil
}

func persistAcceptedBlock(ctx context.Context, cfg *Cfg, block *cltypes.SignedBeaconBlock) error {
	if err := cfg.indiciesDB.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}); err != nil {
		return err
	}
	cfg.emitter.NotifyBlockIndicesChanged()
	return nil
}

func retryPendingBlockWrite(ctx context.Context, cfg *Cfg) error {
	pending := cfg.pendingBlockWrite
	if pending == nil {
		return nil
	}
	block := pending.block
	for {
		err := persistAcceptedBlock(ctx, cfg, block)
		if err == nil && pending.collectExecution {
			if err = cfg.blockCollector.AddBlock(block.Block); err != nil {
				err = fmt.Errorf("failed to add block to collector: %w", err)
			}
		}
		if err == nil {
			cfg.pendingBlockWrite = nil
			if cfg.peerDas != nil {
				cfg.peerDas.BackfillCustodyColumns(block.Block.Slot, block.Block.Slot)
			}
			return nil
		}
		log.Warn("[Caplin] failed to persist accepted block, retrying", "slot", block.Block.Slot, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

/*

this graph describes the state transitions for cl

digraph {
    compound=true;
    subgraph cluster_0 {
        label="syncing";
        DownloadHistoricalBlocks;
        ForwardSync;
    }



    subgraph cluster_1 {
        label="head";
        ChainTipSync; ForkChoice; CleanupAndPruning; SleepForSlot;
    }


    DownloadHistoricalBlocks -> ForwardSync
    ForwardSync -> ChainTipSync
    ChainTipSync -> ForkChoice;
    ForkChoice -> CleanupAndPruning;
    ForkChoice -> NotInSync
    NotInSync -> ForwardSync
    SleepForSlot -> ChainTipSync

    CleanupAndPruning -> SleepForSlot
}

*/

// ConsensusClStages creates a stage loop container to be used to run caplin
func ConsensusClStages() *clstages.StageGraph[*Cfg, Args] {
	// clstages run in a single thread - so we don't need to worry about any synchronization.
	return &clstages.StageGraph[*Cfg, Args]{
		// the ArgsFunc is run after every stage. It is passed into the transition function, and the same args are passed into the next stage.
		ArgsFunc: func(ctx context.Context, cfg *Cfg) (args Args) {
			var err error
			args.peers, err = cfg.rpc.Peers()
			if err != nil {
				log.Error("failed to get sentinel peer count", "err", err)
				args.peers = 0
			}
			args.hasDownloaded = cfg.hasDownloaded
			args.seenSlot = cfg.forkChoice.HighestSeen()
			args.seenEpoch = args.seenSlot / cfg.beaconCfg.SlotsPerEpoch
			args.targetSlot = cfg.ethClock.GetCurrentSlot()
			args.atForwardSyncTip = cfg.forwardSyncTipRoot != (common.Hash{}) &&
				cfg.forwardSyncTipRoot == cfg.forkChoice.HighestSeenRoot() &&
				args.targetSlot < cfg.forwardSyncTipSlot+cfg.beaconCfg.SlotsPerEpoch
			cfg.forkChoice.OnTick(uint64(cfg.ethClock.GetSlotTime(args.targetSlot).UnixMilli()))
			if head, _, err := cfg.forkChoice.GetHead(nil); err != nil {
				log.Debug("[Caplin] failed to read the fork choice head", "err", err)
			} else {
				args.headUnpublished = head != cfg.syncedData.HeadRoot()
			}
			// Note that the target epoch is always one behind. this is because we are always behind in the current epoch, so it would not be very useful.
			// Guard against uint64 underflow at genesis (GetCurrentEpoch() == 0).
			if currentEpoch := cfg.ethClock.GetCurrentEpoch(); currentEpoch > 0 {
				args.targetEpoch = currentEpoch - 1
			}
			refreshStatusFromForkChoice(cfg)
			return
		},
		Stages: map[string]clstages.Stage[*Cfg, Args]{
			DownloadHistoricalBlocks: {
				Description: "Download historical blocks",
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if x := MetaCatchingUp(args); x != "" {
						return x
					}
					return ChainTipSync
				},
				ActionFunc: func(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
					saveFinalizedStateOnDiskIfNeeded(cfg.forkChoice, cfg.beaconCfg, cfg.dirs, cfg.state.Slot(), &cfg.savedFinalizedRoot)
					stateRoot, err := cfg.state.HashSSZ()
					if err != nil {
						return err
					}
					startingRoot, err := cfg.state.BlockRoot()
					if err != nil {
						return err
					}
					if cfg.state.Slot() == 0 {
						// Initialize syncedData so Syncing() returns false at genesis.
						// Without this, the VC gets 503 "beacon node is syncing" forever.
						if err := cfg.syncedData.OnHeadStateWithBlockRoot(cfg.state, startingRoot); err != nil {
							err = fmt.Errorf("failed to set genesis head state: %w", err)
							if sleepErr := common.Sleep(ctx, genesisRetryDelay); sleepErr != nil {
								return errors.Join(err, sleepErr)
							}
							return err
						}
						// Mark forkchoice as synced so OnAttestation processes attestations.
						cfg.forkChoice.SetSynced(true)
						// Write genesis beacon block to DB so block production can find the parent block.
						if err := writeGenesisBeaconBlock(ctx, cfg); err != nil {
							err = fmt.Errorf("failed to write genesis beacon block: %w", err)
							if sleepErr := common.Sleep(ctx, genesisRetryDelay); sleepErr != nil {
								return errors.Join(err, sleepErr)
							}
							return err
						}
						// A genesis start has no block history to download.
						cfg.antiquary.NotifyBackfilled()
						cfg.hasDownloaded = true
						cfg.state = nil // Release the state
						return nil
					}

					startingSlot := cfg.state.LatestBlockHeader().Slot
					logger.Debug(
						"Backward sync starting",
						"slot", startingSlot,
						"stateVersion", cfg.state.Version(),
						"stateRoot", common.Hash(stateRoot),
						"blockRoot", common.Hash(startingRoot),
					)
					downloader := network2.NewBackwardBeaconDownloader(ctx, cfg.rpc, cfg.sn, cfg.executionClient, cfg.indiciesDB, cfg.beaconCfg)
					downloader.SetCurrentSlotSampler(cfg.ethClock.GetCurrentSlot)
					downloader.SetGloasSuccessorValidator(network2.NewGloasSuccessorValidator(cfg.state, startingRoot, cfg.caplinConfig.AcceptAttesterSlashings))
					downloader.SetGloasEnvelopeSignatureValidator(cfg.state)
					if checkpoint_sync.RemoteCheckpointSyncEnabled(cfg.caplinConfig) {
						if urls := clparams.GetCustomCheckpointSyncEndpoints(); len(urls) > 0 {
							downloader.SetHTTPFallbackURL(urls[0])
						}
					}

					hrCfg := StageHistoryReconstruction(downloader, cfg.antiquary, cfg.sn, cfg.indiciesDB, cfg.executionClient, cfg.beaconCfg, cfg.caplinConfig, false, startingRoot, startingSlot, cfg.dirs.Tmp, 600*time.Millisecond, cfg.blockCollector, cfg.blockReader, cfg.blobStore, logger, cfg.forkChoice, cfg.blobDownloader)
					if cfg.blockSnapshotTipFn != nil {
						hrCfg.SetBlockSnapshotTipFn(cfg.blockSnapshotTipFn)
					}
					if err := SpawnStageHistoryDownload(hrCfg, ctx, logger); err != nil {
						cfg.hasDownloaded = false
						if sleepErr := common.Sleep(ctx, time.Second); sleepErr != nil {
							return errors.Join(err, sleepErr)
						}
						return err
					}
					cfg.hasDownloaded = true
					cfg.state = nil // Release the state
					return nil
				},
			},
			ForwardSync: {
				Description: `if we are 1 or more epochs behind, we download in parallel by epoch`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if cfg.pendingBlockWrite != nil {
						return ChainTipSync
					}
					if cfg.chainTipGap != nil {
						return ForkChoice
					}
					// If forward sync is stale (no progress), go directly to ChainTipSync
					// so gossip can deliver blocks that range requests cannot.
					if errors.Is(err, ErrForwardSyncStale) {
						return ChainTipSync
					}
					if args.atForwardSyncTip {
						return ForkChoice
					}
					if x := catchUpPublishingHead(args); x != "" {
						return x
					}
					if args.headUnpublished && args.seenSlot < args.targetSlot {
						return ForkChoice
					}
					return ChainTipSync
				},
				ActionFunc: forwardSync,
			},
			ChainTipSync: {
				Description: `if we are within the epoch but not at head, we run catchupblocks`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if cfg.pendingBlockWrite != nil {
						return ChainTipSync
					}
					if cfg.safeUpdatePending || chainTipGapOpen(cfg) {
						return ForkChoice
					}
					if x := catchUpPublishingHead(args); x != "" {
						return x
					}
					return ForkChoice
				},
				ActionFunc: chainTipSync,
			},
			ForkChoice: {
				Description: `fork choice stage. We will send all fork choise things here
				also, we will wait up to delay seconds to deal with attestations + side forks`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if cfg.forkChoiceWaitingForIndices {
						return CleanupAndPruning
					}
					if cfg.forkChoiceSuperseded {
						return ForkChoice
					}
					next := MetaCatchingUp(args)
					// A gap part waits for a ForkChoice pass that published the head and the safe block. An epoch lag
					// goes to ForwardSync, which runs as a gap part while a gap is open.
					published := err == nil && !cfg.safeUpdatePending
					if published && (next == "" || next == ChainTipSync) && chainTipGapOpen(cfg) {
						// The head can change after publication. Give it one more pass
						// per part so continuous changes cannot starve the download.
						if args.headUnpublished && !cfg.chainTipGap.retriedHead {
							cfg.chainTipGap.retriedHead = true
							return ForkChoice
						}
						cfg.chainTipGapPartPending = true
						return ForwardSync
					}
					if next != "" {
						return next
					}
					return CleanupAndPruning
				},
				ActionFunc: doForkchoiceRoutine,
			},
			CleanupAndPruning: {
				Description: `cleanup and pruning is done here`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if cfg.forkChoiceWaitingForIndices {
						return SleepForSlot
					}
					if x := MetaCatchingUp(args); x != "" {
						return x
					}
					// Gossip can import the slot's block during ForkChoice or this stage, and SleepForSlot polls the
					// head only from Gloas on.
					if args.headUnpublished && args.seenSlot >= args.targetSlot && time.Since(cfg.forkChoiceRerunAt) >= sleepForSlotRewakeInterval {
						cfg.forkChoiceRerunAt = time.Now()
						return ForkChoice
					}
					return SleepForSlot
				},
				ActionFunc: cleanupAndPruning,
			},
			WaitForPeers: {
				Description: `brief wait for peer discovery when no peers are available`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if x := MetaCatchingUp(args); x != "" {
						return x
					}
					return ChainTipSync
				},
				ActionFunc: func(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
					// Wait 1 second before re-checking peers. Short enough to react
					// quickly once peers appear, long enough to avoid busy-looping.
					select {
					case <-time.After(1 * time.Second):
					case <-ctx.Done():
					}
					return nil
				},
			},
			SleepForSlot: {
				Description: `sleep until the next slot`,
				TransitionFunc: func(cfg *Cfg, args Args, err error) string {
					if cfg.safeUpdatePending {
						return ChainTipSync
					}
					if cfg.forkChoiceWaitingForIndices {
						return ForkChoice
					}
					if x := catchUpPublishingHead(args); x != "" {
						return x
					}
					if cfg.sleepForSlotHeadChanged {
						return ForkChoice
					}
					return ChainTipSync
				},
				ActionFunc: func(ctx context.Context, logger log.Logger, cfg *Cfg, args Args) error {
					if cfg.forkChoiceWaitingForIndices {
						timer := time.NewTimer(sleepForSlotRewakeInterval)
						defer timer.Stop()
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-cfg.forkChoiceIndicesChanged:
						case <-timer.C:
						}
						return nil
					}
					if cfg.safeUpdatePending {
						return nil
					}
					nextSlot := args.seenSlot + 1
					wake, headChanged, err := waitForNextSlotOrHeadChange(
						ctx, nextSlot, cfg.beaconCfg, cfg.forkChoice, cfg.syncedData, cfg.ethClock, cfg.sleepForSlotLastWake, cfg.committedRoot, cfg.committedExecutionHead,
					)
					cfg.safeUpdatePending = wake.safeChanged
					cfg.sleepForSlotHeadChanged = headChanged
					if headChanged {
						cfg.sleepForSlotLastWake = wake
					}
					return err
				},
			},
		},
	}
}

const genesisRetryDelay = time.Second

// writeGenesisBeaconBlock writes a synthetic genesis beacon block to the DB.
func writeGenesisBeaconBlock(ctx context.Context, cfg *Cfg) error {
	if cfg.state == nil {
		return nil
	}
	version := cfg.state.Version()
	genesisBlock := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, version)
	blk := genesisBlock.Block
	header := cfg.state.LatestBlockHeader()
	blk.Slot = header.Slot
	blk.ProposerIndex = header.ProposerIndex
	blk.ParentRoot = header.ParentRoot
	stateRoot, err := cfg.state.HashSSZ()
	if err != nil {
		return fmt.Errorf("failed to compute genesis state root: %w", err)
	}
	blk.StateRoot = stateRoot

	// The genesis block body is BeaconBlockBody() with all default/empty values per the spec.
	// SyncAggregate needs preset-aware bitvector sizing; ExecutionPayload sub-fields
	// must be initialized (non-nil) for SSZ encoding.
	body := blk.Body
	if version >= clparams.AltairVersion {
		body.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(cfg.beaconCfg.SyncCommitteeSize) / 8)
	}
	// [Modified in Gloas:EIP7732] GLOAS blocks do not have ExecutionPayload in the body.
	if version >= clparams.BellatrixVersion && version < clparams.GloasVersion {
		body.ExecutionPayload.Extra = solid.NewExtraData()
		body.ExecutionPayload.Transactions = &solid.TransactionsSSZ{}
		if version >= clparams.CapellaVersion {
			body.ExecutionPayload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.beaconCfg.MaxWithdrawalsPerPayload), 44)
		}
	}
	if version >= clparams.GloasVersion {
		if bid := cfg.state.GetLatestExecutionPayloadBid(); bid != nil {
			body.SignedExecutionPayloadBid.Message = bid
		}
	}

	bodyRoot, err := body.HashSSZ()
	if err != nil {
		return fmt.Errorf("genesis body HashSSZ failed: %w", err)
	}
	if bodyRoot != header.BodyRoot {
		// Body root mismatch means our reconstructed genesis block body does not
		// match what the genesis state's LatestBlockHeader expects. This can happen
		// when using an external genesis generator (e.g. ethereum-genesis-generator)
		// that initializes the body differently.
		// Log a warning and skip writing the genesis block. The genesis block is
		// synthetic (slot 0) and never actually produced by a validator. Fork choice
		// already tracks the anchor root from initialization, and peers won't request
		// the genesis block by root in normal operation. Subsequent real blocks
		// (slot 1+) will be written normally.
		log.Warn("Genesis body root mismatch — skipping genesis block write",
			"computed", fmt.Sprintf("%x", bodyRoot),
			"expected", fmt.Sprintf("%x", header.BodyRoot))
		return nil
	}

	return cfg.indiciesDB.Update(ctx, func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, genesisBlock, true)
	})
}

// highestSeenStatusHead returns the highest seen root and its slot, or the finalized checkpoint without one. The slot
// is read from the root's header, because fork choice stores the highest seen root and slot separately.
func highestSeenStatusHead(cfg *Cfg, fc solid.Checkpoint) (common.Hash, uint64) {
	if root := cfg.forkChoice.HighestSeenRoot(); root != (common.Hash{}) {
		if header, ok := cfg.forkChoice.GetHeader(root); ok {
			return root, header.Slot
		}
	}
	return fc.Root, fc.Epoch * cfg.beaconCfg.SlotsPerEpoch
}

// refreshStatusFromForkChoice updates the advertised P2P status using local forkchoice state.
func refreshStatusFromForkChoice(cfg *Cfg) {
	fc := cfg.forkChoice.FinalizedCheckpoint()
	// Use the actual fork-choice head so peers see a head_root that corresponds
	// to head_slot, instead of the finalized root which lags behind. Lighthouse
	// (and other CLs) penalize peers whose head_root maps to a slot far below
	// head_slot as "useless peers".
	headRoot, headSlot, err := cfg.forkChoice.GetHead(nil)
	if err != nil {
		// GetHead can fail during initial sync when the fork graph is sparse.
		// Fall back to the highest-seen block so peers see a
		// consistent head rather than slot 0 which would get us banned.
		headRoot, headSlot = highestSeenStatusHead(cfg, fc)
	}
	if err := cfg.rpc.SetStatus(fc.Root, fc.Epoch, headRoot, headSlot); err != nil {
		log.Trace("Could not refresh status", "err", err)
	}
}
