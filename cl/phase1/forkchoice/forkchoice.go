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

package forkchoice

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	statelru "github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/optimistic"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/diagnostics/metrics"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"
)

var currentStateCopy = metrics.GetOrCreateSummary("caplin_forkchoice_current_state_copy")

// ForkNode is a struct that represents a node in the fork choice tree.
type ForkNode struct {
	Slot           uint64      `json:"slot,string"`
	BlockRoot      common.Hash `json:"block_root"`
	ParentRoot     common.Hash `json:"parent_root"`
	JustifiedEpoch uint64      `json:"justified_epoch,string"`
	FinalizedEpoch uint64      `json:"finalized_epoch,string"`
	Weight         uint64      `json:"weight,string"`
	Validity       string      `json:"validity"`
	ExecutionBlock common.Hash `json:"execution_block_hash"`
}

const (
	checkpointsPerCache                = 1024
	maxCheckpointStates                = 10
	maxConcurrentTargetCommitteeBuilds = 2
	maxTargetCheckpointBlockAge        = 4
	allowedCachedStates                = 8
	queueCacheSize                     = 128
	pendingELPayloadsShrinkCap         = 256 // drain releases the backing array when cap exceeds this
	maxPendingELPayloads               = 1024
)

func StallHorizonEpoch(blockEpoch uint64) uint64 {
	return blockEpoch + maxTargetCheckpointBlockAge
}

type randaoDelta struct {
	epoch uint64
	delta common.Hash
}

type stallObservation struct {
	clockSlot   uint64
	highestSeen uint64
}

type finalityCheckpoints struct {
	finalizedCheckpoint         solid.Checkpoint
	currentJustifiedCheckpoint  solid.Checkpoint
	previousJustifiedCheckpoint solid.Checkpoint
}

type preverifiedAppendListsSizes struct {
	validatorLength           uint64
	historicalRootsLength     uint64
	historicalSummariesLength uint64
}

// pendingEnvelopeRetryBooking holds back the next retry of a pending envelope until at. A probe booking paces reads of
// column storage; an attempt booking (attempt) paces applying the envelope. A caller that has news of new columns
// retries through a probe booking (ignoreProbe) but never through an attempt booking.
type pendingEnvelopeRetryBooking struct {
	at      time.Time
	attempt bool
}

type ForkChoiceStore struct {
	fastConfirmation       *fastConfirmationTracker
	timeMs                 atomic.Uint64
	highestSeen            atomic.Uint64
	highestSeenRoot        atomic.Value // common.Hash
	stallObservation       atomic.Pointer[stallObservation]
	blocksProcessing       atomic.Int64
	blockImportPrepareHook func()
	blockImportsInFlight   map[common.Hash]chan struct{}
	executionHeadLock      *semaphore.Weighted
	lastExecutionHead      atomic.Value // common.Hash
	// all of *solid.Checkpoint type
	justifiedCheckpoint           atomic.Value
	finalizedCheckpoint           atomic.Value
	unrealizedJustifiedCheckpoint atomic.Value
	unrealizedFinalizedCheckpoint atomic.Value
	acceptAttesterSlashings       bool
	checkpointPromotionEpoch      uint64 // latest epoch whose start-of-epoch promotion was handled, guarded by mu

	proposerBoostRoot              atomic.Value
	slotStartsRunThrough           uint64 // latest slot whose slot-start work has run, guarded by mu
	deferredSlotStarts             deferredSlotStarts
	headHash                       common.Hash
	headSlot                       uint64
	headPayloadStatus              cltypes.PayloadStatus
	fallbackHead                   *publishedHead
	selectedHead                   atomic.Pointer[publishedHead] // cleared when a payload decision can change the selection
	lastPublishedHead              atomic.Pointer[publishedHead] // retains the selected variant and fallback reason during block import
	genesisTime                    uint64
	genesisValidatorsRoot          common.Hash
	anchorExecutionPayloadBid      *cltypes.ExecutionPayloadBid
	weights                        map[common.Hash]uint64
	headSet                        map[common.Hash]struct{}
	hotSidecars                    map[common.Hash][]*cltypes.BlobSidecar // Set of sidecars that are not yet processed.
	verifiedExecutionPayload       *lru.Cache[common.Hash, struct{}]
	verifiedExecutionPayloadHashes *lru.Cache[common.Hash, common.Hash]
	executionPayloadRoots          map[common.Hash]map[common.Hash]struct{}
	// Each key is an execution block hash marked INVALID. A nil value stores only the verdict.
	// Keep it while a cached beacon root maps to the hash or the hash matches the BlockHash
	// of a retained block's inline payload.
	//
	// A stored *optimisticPayload also records the execution parent hash. These links survive
	// cache eviction. Pruning keeps links reachable from the anchor bid, retained blocks,
	// or in-flight block imports.
	invalidatedExecutionPayloads sync.Map
	optimisticPayloads           sync.Map // execution hash -> *optimisticPayload
	// Carries an invalid verdict until the caller makes it durable, since the bounded
	// caches below can evict in between. Not refcounted, so the writer clears its own key.
	inFlightInvalidPayloads *sync.Map
	// [New in Gloas:EIP7732] Track execution payload validation status by execution block hash.
	// Used to check if parent execution payload has been validated/invalidated for gossip validation.
	executionPayloadStatus   *lru.Cache[common.Hash, execution_client.PayloadStatus]
	payloadStatusByRoot      *lru.Cache[common.Hash, execution_client.PayloadStatus]
	pendingEnvelopeApplyGate sync.Map // blockRoot -> chan struct{}: admits one apply of a parked envelope per root, closed when it ends
	envelopeAppliesMu        sync.Mutex
	envelopeApplies          map[common.Hash]int // envelope applies past the signature check, by block root
	// [New in Gloas:EIP7732] Track execution payload gas_limit by execution block hash.
	// Used by block production and bid gossip.
	executionPayloadGasLimit *lru.Cache[common.Hash, uint64]
	gossipEnvelopes          *lru.Cache[common.Hash, *cltypes.SignedExecutionPayloadEnvelope]
	// childrens
	childrens sync.Map

	hasEquivocator bool

	// Use go map because this is actually an unordered set
	equivocatingIndicies []byte
	// Bit set of the indices in attester slashings that passed validation. It differs from equivocatingIndicies, which
	// also gets the indices of a slashing with no slashable validator.
	seenAttesterSlashingIndices []byte
	// unappliedSlashings maps the hashes of block slashings that failed the check against the justified state to the
	// slot of the carrying block. Gossip ignores a copy while it cannot slash on the head, or while there is no head. The
	// hash is of the SSZ encoding: the hash tree root depends on the indices limit of the fork, and one aggregate
	// signature can fit several signer lists.
	unappliedSlashings map[[sha256.Size]byte]uint64

	forkGraph   fork_graph.ForkGraph
	blobStorage blob_storage.BlobStorage
	peerDas     das.PeerDas
	// Per-block unrealized checkpoints (spec: store.unrealized_justifications)
	unrealizedJustifications sync.Map // blockRoot -> solid.Checkpoint
	unrealizedFinalizations  sync.Map // blockRoot -> solid.Checkpoint
	// Serializes checkpointStates inserts and evictions with justified promotion,
	// so an eviction pass never deletes the current justified state.
	checkpointStatesMu sync.Mutex
	// I use the cache due to the convenient auto-cleanup feauture.
	checkpointStates   sync.Map // We keep ssz snappy of it as the full beacon state is full of rendundant data.
	publicKeysRegistry public_keys_registry.PublicKeyRegistry
	localValidators    *validator_params.ValidatorParams

	checkpointStateBuilds singleflight.Group
	// copyDestinations holds copy destinations of current states, so CopyInto reuses their
	// buffers and trees. The states stay resident: it is a fixed reservation, not a cache the GC
	// can free.
	copyDestinations    chan *state.CachingBeaconState
	targetStateBuildsMu sync.Mutex
	targetStateBuilds   map[solid.Checkpoint]*targetStateBuild

	latestMessages *latestMessagesStore
	// pendingVotes holds, per slot and validator, the votes whose slot has not passed. The start of the next slot
	// applies them. Guarded by mu.
	pendingVotes map[uint64]map[uint64]LatestMessage
	// drainedVotes is the cleared map of the last applied slot, reused for the next queued slot. Guarded by mu.
	drainedVotes      map[uint64]LatestMessage
	voteTally         voteTally
	syncedDataManager *synced_data.SyncedDataManager
	// We keep track of them so that we can forkchoice with EL.
	eth2Roots             *lru.Cache[common.Hash, common.Hash] // ETH2 root -> ETH1 hash
	validatedHead         common.Hash
	verifiedFinalizedSlot atomic.Uint64
	// preverifid sizes and other data collection
	preverifiedSizes    *lru.Cache[common.Hash, preverifiedAppendListsSizes]
	finalityCheckpoints *lru.Cache[common.Hash, finalityCheckpoints]
	anchorFinality      finalityCheckpoints
	totalActiveBalances *lru.Cache[common.Hash, uint64]
	// Randao mixes
	randaoMixesLists *lru.Cache[common.Hash, []byte]
	ancestors        *lru.Cache[ancestorKey, ForkChoiceNode]
	randaoDeltas     *lru.Cache[common.Hash, randaoDelta] // small entry can be lots of elements.
	// participation tracking
	participation *lru.Cache[uint64, *solid.ParticipationBitList] // epoch -> [participation]

	// consolidations/pending deposits/withdrawals
	pendingConsolidations *lru.Cache[common.Hash, *solid.ListSSZ[*solid.PendingConsolidation]]
	pendingDeposits       *lru.Cache[common.Hash, *solid.ListSSZ[*solid.PendingDeposit]]
	partialWithdrawals    *lru.Cache[common.Hash, *solid.ListSSZ[*solid.PendingPartialWithdrawal]]

	proposerLookahead *lru.Cache[common.Hash, solid.Uint64VectorSSZ]

	mu                             sync.RWMutex
	attesterSlashingMu             sync.Mutex // one slashing at a time copies keys and verifies outside mu
	payloadPreparation             PayloadPreparationImports
	executionPayloadValidationOnce sync.Once
	executionPayloadValidation     chan struct{}

	// EL
	engine execution_client.ExecutionEngine

	// operations pool
	operationsPool pool.OperationsPool
	beaconCfg      *clparams.BeaconChainConfig

	emitters *beaconevents.EventEmitter
	// event sends queued under f.mu, emitted after release (see queueEmit)
	queuedEmits             []func()
	queuedPrunes            []uint64
	queuedOperationPrunes   []solid.Checkpoint
	operationPruneMu        sync.Mutex
	operationPruneTarget    solid.Checkpoint
	operationPrunePending   bool
	operationPruneRunning   bool
	synced                  atomic.Bool
	ethClock                eth_clock.EthereumClock
	optimisticStore         optimistic.OptimisticStore
	probabilisticHeadGetter bool

	// [New in Gloas:EIP7732]
	ptcVoteMu                    sync.Mutex // protects live payload vote updates, paired reads, and first-valid gossip tracking
	payloadTimelinessVote        sync.Map   // map[common.Hash][clparams.PtcSize]int8 (0=unvoted, 1=true, -1=false)
	payloadDataAvailabilityVote  sync.Map   // map[common.Hash][clparams.PtcSize]int8 (0=unvoted, 1=true, -1=false)
	payloadAttestationSeen       map[payloadAttestationSeenKey]struct{}
	payloadAttestationPrunedSlot uint64
	payloadAttestationContexts   *payloadAttestationValidationContexts
	// [New in Gloas:EIP7732] Block timeliness tracking.
	// Pre-GLOAS: stores [block_timely, false] (only index 0 is meaningful).
	// Post-GLOAS: stores [block_timely, payload_timely] — two independent booleans.
	blockTimeliness sync.Map // map[common.Hash][clparams.NumBlockTimelinessDeadlines]bool
	// [New in Gloas:EIP7732]
	gloasWeightTree *gloasWeightTree
	// Gloas gossips the block and its envelope separately, so either can arrive first.
	// OnBlock retries a received envelope queued under its beacon block root. Envelopes
	// can also wait here for data columns, an EL verdict, or an index write after storage.
	pendingEnvelopes         *lru.Cache[common.Hash, *cltypes.SignedExecutionPayloadEnvelope]
	envelopeGossipAdmissions ExecutionPayloadEnvelopeAdmissions
	// Booking that holds back the next retry of a pending envelope, by block root. The background retry and
	// a proposal's retry of its parent share it.
	dataAvailableEnvelopeRetryAt *lru.Cache[common.Hash, *pendingEnvelopeRetryBooking]
	dataAvailableEnvelopeRetryMu sync.Mutex // makes the due check and the booking of a retry one step

	// The separate queue preserves local origin across retries. Only locally built
	// envelopes may skip the builder signature check.
	pendingLocalSelfBuildEnvelopes *lru.Cache[common.Hash, *cltypes.SignedExecutionPayloadEnvelope]
	parentBuilderExitsOnce         sync.Once
	parentBuilderExits             *lru.Cache[common.Hash, []solid.BuilderExitRequest]

	// Sync retries NewPayload for envelopes already stored by fork choice. The beacon
	// block supplies the parent beacon root and the bid commitments used to derive versioned hashes.
	pendingELPayloadsMu         sync.Mutex
	pendingELPayloads           []PendingELPayload
	payloadValidationOnce       sync.Once
	payloadValidationAdmission  chan struct{}
	envelopeIndexWrites         sync.Map
	envelopeIndexRepairs        envelopeIndexRepairTracker
	executionPayloadFirstSeenMu sync.Mutex
	executionPayloadFirstSeen   map[common.Hash]executionPayloadArrival
	pendingEnvelopeArrivalOnce  sync.Once
	pendingEnvelopeArrivalMu    sync.Mutex
	pendingEnvelopeArrival      *statelru.Cache[pendingEnvelopeArrivalKey, time.Time]

	// db is used to persist execution payload indices (block number/hash) when an envelope
	// is accepted in OnExecutionPayload. May be nil (e.g. in tests), in which case the
	// index writes are skipped.
	db kv.RwDB
}

type envelopeIndexWrite struct {
	done     chan struct{}
	err      error
	envelope *cltypes.SignedExecutionPayloadEnvelope
}

type pendingEnvelopeArrivalKey struct {
	root     common.Hash
	envelope *cltypes.SignedExecutionPayloadEnvelope
}

type executionPayloadArrival struct {
	receivedAt time.Time
	slot       uint64
}

// PendingELPayload holds a block+envelope pair that needs to be fed to the EL.
type PendingELPayload struct {
	Block    *cltypes.SignedBeaconBlock
	Envelope *cltypes.SignedExecutionPayloadEnvelope
}

type childrens struct {
	childrenHashes []common.Hash
	parentSlot     uint64 // we keep this one for pruning
}

// NewForkChoiceStore initialize a new store from the given anchor state, either genesis or checkpoint sync state.
func NewForkChoiceStore(
	ethClock eth_clock.EthereumClock,
	anchorState *state.CachingBeaconState,
	engine execution_client.ExecutionEngine,
	operationsPool pool.OperationsPool,
	forkGraph fork_graph.ForkGraph,
	emitters *beaconevents.EventEmitter,
	syncedDataManager *synced_data.SyncedDataManager,
	blobStorage blob_storage.BlobStorage,
	publicKeysRegistry public_keys_registry.PublicKeyRegistry,
	localValidators *validator_params.ValidatorParams,
	probabilisticHeadGetter bool,
	db kv.RwDB,
) (*ForkChoiceStore, error) {
	anchorRoot, err := anchorState.BlockRoot()
	if err != nil {
		return nil, err
	}

	slot := anchorState.Slot()
	anchorEpoch := state.Epoch(anchorState.BeaconState)
	if slot%anchorState.BeaconConfig().SlotsPerEpoch != 0 && anchorState.LatestBlockHeader().Slot == slot {
		// A checkpoint block that is not at an epoch start is also the checkpoint at the next
		// epoch start. A state advanced past its block keeps the epoch of its own slot.
		anchorEpoch++
	}
	anchorCheckpoint := solid.Checkpoint{
		Root:  anchorRoot,
		Epoch: anchorEpoch,
	}

	verifiedExecutionPayload, err := lru.New[common.Hash, struct{}](65536)
	if err != nil {
		return nil, err
	}
	eth2Roots, err := lru.New[common.Hash, common.Hash](checkpointsPerCache)
	if err != nil {
		return nil, err
	}

	randaoMixesLists, err := lru.New[common.Hash, []byte](allowedCachedStates)
	if err != nil {
		return nil, err
	}

	randaoDeltas, err := lru.New[common.Hash, randaoDelta](checkpointsPerCache)
	if err != nil {
		return nil, err
	}

	finalityCache, err := lru.New[common.Hash, finalityCheckpoints](checkpointsPerCache)
	if err != nil {
		return nil, err
	}

	preverifiedSizes, err := lru.New[common.Hash, preverifiedAppendListsSizes](checkpointsPerCache * 10)
	if err != nil {
		return nil, err
	}
	preverifiedSizes.Add(anchorRoot, preverifiedAppendListsSizes{
		validatorLength:           uint64(anchorState.ValidatorLength()),
		historicalRootsLength:     anchorState.HistoricalRootsLength(),
		historicalSummariesLength: anchorState.HistoricalSummariesLength(),
	})

	totalActiveBalances, err := lru.New[common.Hash, uint64](checkpointsPerCache * 10)
	if err != nil {
		return nil, err
	}

	participation, err := lru.New[uint64, *solid.ParticipationBitList](16)
	if err != nil {
		return nil, err
	}

	partialWithdrawals, err := lru.New[common.Hash, *solid.ListSSZ[*solid.PendingPartialWithdrawal]](queueCacheSize)
	if err != nil {
		return nil, err
	}

	pendingConsolidations, err := lru.New[common.Hash, *solid.ListSSZ[*solid.PendingConsolidation]](queueCacheSize)
	if err != nil {
		return nil, err
	}

	pendingDeposits, err := lru.New[common.Hash, *solid.ListSSZ[*solid.PendingDeposit]](queueCacheSize)
	if err != nil {
		return nil, err
	}
	proposerLookahead, err := lru.New[common.Hash, solid.Uint64VectorSSZ](queueCacheSize * int(anchorState.BeaconConfig().SlotsPerEpoch))
	if err != nil {
		return nil, err
	}
	if anchorState.LatestBlockHeader().Slot/anchorState.BeaconConfig().SlotsPerEpoch == state.Epoch(anchorState) {
		anchorLookahead := solid.NewUint64VectorSSZ(anchorState.ProposerLookahead().Length())
		anchorState.ProposerLookahead().CopyTo(anchorLookahead)
		proposerLookahead.Add(anchorRoot, anchorLookahead)
	}

	// [New in Gloas:EIP7732] LRU cache for pending envelopes waiting for their block
	pendingEnvelopes, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	if err != nil {
		return nil, err
	}

	dataAvailableEnvelopeRetryAt, err := lru.New[common.Hash, *pendingEnvelopeRetryBooking](queueCacheSize)
	if err != nil {
		return nil, err
	}

	// [New in Gloas:EIP7732] Separate queue for locally-produced self-build envelopes
	pendingLocalSelfBuildEnvelopes, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	if err != nil {
		return nil, err
	}

	// [New in Gloas:EIP7732] Track execution payload validation status by execution block hash
	executionPayloadStatus, err := lru.New[common.Hash, execution_client.PayloadStatus](checkpointsPerCache)
	if err != nil {
		return nil, err
	}
	payloadStatusByRoot, err := lru.New[common.Hash, execution_client.PayloadStatus](checkpointsPerCache)
	if err != nil {
		return nil, err
	}

	// [New in Gloas:EIP7732] Track execution payload gas_limit by execution block hash
	executionPayloadGasLimit, err := lru.New[common.Hash, uint64](checkpointsPerCache)
	if err != nil {
		return nil, err
	}
	gossipEnvelopes, err := lru.New[common.Hash, *cltypes.SignedExecutionPayloadEnvelope](queueCacheSize)
	if err != nil {
		return nil, err
	}
	payloadAttestationContexts, err := newPayloadAttestationValidationContexts()
	if err != nil {
		return nil, err
	}

	publicKeysRegistry.ResetAnchor(anchorState)
	participation.Add(state.Epoch(anchorState.BeaconState), anchorState.CurrentEpochParticipation().Copy())

	// The caller's anchor state can carry a stale cached total, so take it from the fork graph's rescanned copy.
	anchorTotalActiveBalance := anchorState.GetTotalActiveBalance()
	if forkGraph != nil {
		if current := forkGraph.CurrentStateLocked(anchorRoot); current != nil {
			anchorTotalActiveBalance = current.GetTotalActiveBalance()
		}
	}
	totalActiveBalances.Add(anchorRoot, anchorTotalActiveBalance)
	randaoMixesLists.Add(anchorRoot, bytes.Clone(anchorState.RandaoMixes().Bytes()))
	// Seed the eth2Root→eth1Hash mapping for the anchor block so that
	// fork choice can resolve the EL genesis hash at startup.
	var anchorExecutionHash common.Hash
	if anchorState.Version().AfterOrEqual(clparams.GloasVersion) {
		anchorExecutionHash = anchorState.GetLatestBlockHash()
	} else if header := anchorState.LatestExecutionPayloadHeader(); header != nil {
		anchorExecutionHash = header.BlockHash
	}
	if anchorExecutionHash != (common.Hash{}) {
		eth2Roots.Add(anchorRoot, anchorExecutionHash)
		// Also map the zero hash → EL genesis for the finalized checkpoint
		// which starts as zero at genesis.
		eth2Roots.Add(common.Hash{}, anchorExecutionHash)
	}

	headSet := make(map[common.Hash]struct{})
	headSet[anchorRoot] = struct{}{}
	f := &ForkChoiceStore{
		executionHeadLock:              semaphore.NewWeighted(1),
		forkGraph:                      forkGraph,
		equivocatingIndicies:           make([]byte, anchorState.ValidatorLength(), anchorState.ValidatorLength()*2),
		latestMessages:                 newLatestMessagesStore(anchorState.ValidatorLength()),
		eth2Roots:                      eth2Roots,
		engine:                         engine,
		operationsPool:                 operationsPool,
		beaconCfg:                      anchorState.BeaconConfig(),
		copyDestinations:               make(chan *state.CachingBeaconState, copyDestinationsSize),
		preverifiedSizes:               preverifiedSizes,
		finalityCheckpoints:            finalityCache,
		totalActiveBalances:            totalActiveBalances,
		randaoMixesLists:               randaoMixesLists,
		ancestors:                      newAncestorCache(),
		randaoDeltas:                   randaoDeltas,
		headSet:                        headSet,
		weights:                        make(map[common.Hash]uint64),
		participation:                  participation,
		emitters:                       emitters,
		genesisTime:                    anchorState.GenesisTime(),
		syncedDataManager:              syncedDataManager,
		genesisValidatorsRoot:          anchorState.GenesisValidatorsRoot(),
		hotSidecars:                    make(map[common.Hash][]*cltypes.BlobSidecar),
		blobStorage:                    blobStorage,
		ethClock:                       ethClock,
		optimisticStore:                optimistic.NewOptimisticStore(),
		probabilisticHeadGetter:        probabilisticHeadGetter,
		publicKeysRegistry:             publicKeysRegistry,
		verifiedExecutionPayload:       verifiedExecutionPayload,
		inFlightInvalidPayloads:        &sync.Map{},
		localValidators:                localValidators,
		pendingConsolidations:          pendingConsolidations,
		pendingDeposits:                pendingDeposits,
		partialWithdrawals:             partialWithdrawals,
		proposerLookahead:              proposerLookahead,
		pendingEnvelopes:               pendingEnvelopes,
		dataAvailableEnvelopeRetryAt:   dataAvailableEnvelopeRetryAt,
		pendingLocalSelfBuildEnvelopes: pendingLocalSelfBuildEnvelopes,
		executionPayloadStatus:         executionPayloadStatus,
		payloadStatusByRoot:            payloadStatusByRoot,
		executionPayloadGasLimit:       executionPayloadGasLimit,
		gossipEnvelopes:                gossipEnvelopes,
		payloadAttestationContexts:     payloadAttestationContexts,
		db:                             db,
		anchorFinality: finalityCheckpoints{
			finalizedCheckpoint:         anchorState.FinalizedCheckpoint(),
			currentJustifiedCheckpoint:  anchorState.CurrentJustifiedCheckpoint(),
			previousJustifiedCheckpoint: anchorState.PreviousJustifiedCheckpoint(),
		},
	}
	// Cache operations that can evict a root require f.mu because the callback updates executionPayloadRoots.
	f.verifiedExecutionPayloadHashes, err = f.newVerifiedExecutionPayloadHashes(65536)
	if err != nil {
		return nil, err
	}
	if anchorState.Version() >= clparams.GloasVersion {
		if bid := anchorState.GetLatestExecutionPayloadBid(); bid != nil {
			f.anchorExecutionPayloadBid = bid.Copy()
		}
	}
	f.justifiedCheckpoint.Store(anchorCheckpoint)
	f.finalizedCheckpoint.Store(anchorCheckpoint)
	f.verifiedFinalizedSlot.Store(slot)
	f.unrealizedFinalizedCheckpoint.Store(anchorCheckpoint)
	f.unrealizedJustifiedCheckpoint.Store(anchorCheckpoint)
	// Store anchor root in per-block unrealized maps so filter_block_tree
	// lookups succeed for the anchor block without falling through to the fork graph.
	f.unrealizedJustifications.Store(common.Hash(anchorRoot), anchorCheckpoint)
	f.unrealizedFinalizations.Store(common.Hash(anchorRoot), anchorCheckpoint)
	f.proposerBoostRoot.Store(common.Hash{})

	f.highestSeen.Store(anchorState.Slot())
	f.highestSeenRoot.Store(common.Hash(anchorRoot))
	f.timeMs.Store(utils.SecondsToMilliseconds(anchorState.GenesisTime() + anchorState.BeaconConfig().SecondsPerSlot*anchorState.Slot()))
	f.slotStartsRunThrough = f.Slot()

	var anchorTimelinessVotes [clparams.PtcSize]int8
	var anchorDataAvailabilityVotes [clparams.PtcSize]int8
	f.payloadTimelinessVote.Store(common.Hash(anchorRoot), anchorTimelinessVotes)
	f.payloadDataAvailabilityVote.Store(common.Hash(anchorRoot), anchorDataAvailabilityVotes)

	f.gloasWeightTree = newGloasWeightTree(f)

	return f, nil
}

func (f *ForkChoiceStore) InitPeerDas(peerDas das.PeerDas) {
	// this is a hack to inject the peer das
	f.peerDas = peerDas
}

func (f *ForkChoiceStore) GetPeerDas() das.PeerDas {
	return f.peerDas
}

// GetRecentExecutionPayloadStatus looks up the cached payload status by execution block hash.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) GetRecentExecutionPayloadStatus(executionBlockHash common.Hash) (execution_client.PayloadStatus, bool) {
	return f.executionPayloadStatus.Get(executionBlockHash)
}

func (f *ForkChoiceStore) GetRecentExecutionPayloadStatusByRoot(blockRoot common.Hash) (execution_client.PayloadStatus, bool) {
	if f.payloadExecutionHashInvalidated(blockRoot) {
		return execution_client.PayloadStatusInvalidated, true
	}
	return f.payloadStatusAuthority(blockRoot)
}

func (f *ForkChoiceStore) GetCachedParentBuilderExitRequests(blockRoot common.Hash) ([]solid.BuilderExitRequest, bool) {
	f.initParentBuilderExitRequests()
	requests, ok := f.parentBuilderExits.Get(blockRoot)
	return slices.Clone(requests), ok
}

func (f *ForkChoiceStore) cacheParentBuilderExitRequests(blockRoot common.Hash, envelope *cltypes.SignedExecutionPayloadEnvelope) {
	if envelope == nil || envelope.Message == nil || envelope.Message.ExecutionRequests == nil {
		return
	}
	exits := envelope.Message.ExecutionRequests.BuilderExits
	count := 0
	if exits != nil {
		count = exits.Len()
	}
	requests := make([]solid.BuilderExitRequest, count)
	for i := range count {
		request := exits.Get(i)
		if request == nil {
			return
		}
		requests[i] = *request
	}
	f.initParentBuilderExitRequests()
	f.parentBuilderExits.Add(blockRoot, requests)
}

func (f *ForkChoiceStore) initParentBuilderExitRequests() {
	f.parentBuilderExitsOnce.Do(func() {
		var err error
		f.parentBuilderExits, err = lru.New[common.Hash, []solid.BuilderExitRequest](checkpointsPerCache)
		if err != nil {
			panic(err)
		}
	})
}

func (f *ForkChoiceStore) GetExecutionPayloadGasLimit(executionBlockHash common.Hash) (uint64, bool) {
	if f.executionHashMarkedInvalid(executionBlockHash) {
		return 0, false
	}
	return f.executionPayloadGasLimit.Get(executionBlockHash)
}

func (f *ForkChoiceStore) RecordGossipEnvelope(signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) {
	finalizedSlot := f.FinalizedSlot()
	for _, blockRoot := range f.gossipEnvelopes.Keys() {
		held, ok := f.gossipEnvelopes.Peek(blockRoot)
		if ok && (held.Message.Payload.SlotNumber < finalizedSlot || f.forkGraph.HasEnvelope(blockRoot)) {
			f.gossipEnvelopes.Remove(blockRoot)
		}
	}
	f.gossipEnvelopes.Add(signedEnvelope.Message.BeaconBlockRoot, signedEnvelope)
}

func (f *ForkChoiceStore) GetGossipEnvelope(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, bool) {
	signedEnvelope, ok := f.gossipEnvelopes.Peek(blockRoot)
	if !ok {
		return nil, false
	}
	// The payload keeps the parent hash after the block is pruned.
	payload := signedEnvelope.Message.Payload
	if f.executionHashMarkedInvalid(payload.BlockHash) || f.executionHashMarkedInvalid(payload.ParentHash) || f.cutOffByInvalidation(blockRoot) {
		return nil, false
	}
	return signedEnvelope, true
}

// IsBlobDataAvailable returns the local node's assessment of blob data availability
// for a given block. Used by the payload_attestation_data beacon API so PTC validators
// can independently determine the blob_data_available flag.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) IsBlobDataAvailable(blockRoot common.Hash) bool {
	block, ok := f.forkGraph.GetBlock(blockRoot)
	return ok && block != nil && f.envelopeColumnsAvailable(blockRoot, block)
}

// Highest seen returns highest seen slot
func (f *ForkChoiceStore) HighestSeen() uint64 {
	return f.highestSeen.Load()
}

func HeadSlotReady(highestSeen, currentSlot uint64) bool {
	return highestSeen+8 >= currentSlot
}

func (f *ForkChoiceStore) StallObserved(currentSlot uint64) bool {
	observation := f.stallObservation.Load()
	return observation != nil && f.highestSeen.Load() <= observation.highestSeen &&
		currentSlot < observation.clockSlot+f.beaconCfg.SlotsPerEpoch
}

func (f *ForkChoiceStore) MarkStallObserved(clockSlot, highestSeen uint64) {
	f.stallObservation.Store(&stallObservation{clockSlot: clockSlot, highestSeen: highestSeen})
}

func (f *ForkChoiceStore) ClearStallObserved() {
	f.stallObservation.Store(nil)
}

// HasImportedDescendantAfter reports whether a block imported on top of root, on a branch that
// passes get_head's justification and finalization filter and that an invalidation did not cut
// off, is past slot. A correct head has no such descendant, since get_head walks down to a leaf,
// so one means the head is stuck. When root is the selected head, its children count only on a
// payload variant get_head could have walked to. Viability is judged on blocks, not on get_head's
// payload nodes: a block whose children all sit on one variant and are all non-viable is dropped
// even when its other variant is a viable leaf. That needs a long non-finality period and errs
// toward serving duties.
func (f *ForkChoiceStore) HasImportedDescendantAfter(root common.Hash, slot uint64) bool {
	var pending []common.Hash
	for _, child := range f.children(root) {
		if !f.cutOffByInvalidation(child) && f.reachableFromSelectedHead(root, child) {
			pending = append(pending, child)
		}
	}
	if len(pending) == 0 {
		return false
	}
	justified := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	currentEpoch := f.computeEpochAtSlot(f.Slot())
	viable := make(map[common.Hash]*cltypes.BeaconBlockHeader)
	for _, child := range pending {
		f.markViableUncutBlocks(child, viable, currentEpoch, justified)
	}
	for len(pending) > 0 {
		block := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		header, ok := viable[block]
		if !ok {
			continue
		}
		if header.Slot > slot {
			return true
		}
		pending = append(pending, f.children(block)...)
	}
	return false
}

// markViableUncutBlocks collects the viable blocks of the subtree, skipping children an
// invalidation cut off. A block whose children are all cut off is judged as a leaf, as get_head
// judges its EMPTY node.
func (f *ForkChoiceStore) markViableUncutBlocks(blockRoot common.Hash, blocks map[common.Hash]*cltypes.BeaconBlockHeader, currentEpoch uint64, justified solid.Checkpoint) bool {
	header, has := f.forkGraph.GetHeader(blockRoot)
	if !has {
		return false
	}
	anyChild, anyViable := false, false
	for _, child := range f.children(blockRoot) {
		if f.cutOffByInvalidation(child) {
			continue
		}
		anyChild = true
		if f.markViableUncutBlocks(child, blocks, currentEpoch, justified) {
			anyViable = true
		}
	}
	if anyViable || (!anyChild && f.isViableLeaf(blockRoot, header, currentEpoch, justified)) {
		blocks[blockRoot] = header
		return true
	}
	return false
}

// BlockProcessing reports whether an OnBlock call is waiting for the store lock or is active.
// Blocks parked between network-service retries have not entered OnBlock and are not counted.
func (f *ForkChoiceStore) BlockProcessing() bool {
	return f.blocksProcessing.Load() > 0
}

// HighestSeenRoot returns the block root of the highest seen slot.
func (f *ForkChoiceStore) HighestSeenRoot() common.Hash {
	if v := f.highestSeenRoot.Load(); v != nil {
		return v.(common.Hash)
	}
	return common.Hash{}
}

func (f *ForkChoiceStore) children(parent common.Hash) []common.Hash {
	children, ok := f.childrens.Load(parent)
	if !ok {
		return nil
	}
	return children.(childrens).childrenHashes
}

// updateChildren adds a new child to the parent node hash.
func (f *ForkChoiceStore) updateChildren(parentSlot uint64, parent, child common.Hash) {
	cI, ok := f.childrens.Load(parent)
	var c childrens
	if ok {
		c = cI.(childrens)
	}
	c.parentSlot = parentSlot // can be inaccurate.
	if slices.Contains(c.childrenHashes, child) {
		return
	}
	c.childrenHashes = append(c.childrenHashes, child)
	f.childrens.Store(parent, c)
}

// Time returns current time
func (f *ForkChoiceStore) Time() uint64 {
	return f.timeMs.Load() / 1000
}

func (f *ForkChoiceStore) GenesisTime() uint64 {
	return f.genesisTime
}

// ProposerBoostRoot returns proposer boost root
func (f *ForkChoiceStore) ProposerBoostRoot() common.Hash {
	return f.proposerBoostRoot.Load().(common.Hash)
}

// JustifiedCheckpoint returns justified checkpoint
func (f *ForkChoiceStore) JustifiedCheckpoint() solid.Checkpoint {
	return f.justifiedCheckpoint.Load().(solid.Checkpoint)
}

// JustifiedSlot returns the start slot of the justified checkpoint epoch.
func (f *ForkChoiceStore) JustifiedSlot() uint64 {
	return f.computeStartSlotAtEpoch(f.justifiedCheckpoint.Load().(solid.Checkpoint).Epoch)
}

// getUnrealizedJustification returns the per-block unrealized justified checkpoint
// (spec: store.unrealized_justifications[block_root])
func (f *ForkChoiceStore) getUnrealizedJustification(blockRoot common.Hash) (solid.Checkpoint, bool) {
	obj, ok := f.unrealizedJustifications.Load(blockRoot)
	if !ok {
		return solid.Checkpoint{}, false
	}
	return obj.(solid.Checkpoint), true
}

func (f *ForkChoiceStore) FinalizedCheckpoint() solid.Checkpoint {
	return f.finalizedCheckpoint.Load().(solid.Checkpoint)
}

// FinalizedSlot returns the start slot of the finalized checkpoint epoch.
func (f *ForkChoiceStore) FinalizedSlot() uint64 {
	return f.computeStartSlotAtEpoch(f.finalizedCheckpoint.Load().(solid.Checkpoint).Epoch)
}

func (f *ForkChoiceStore) Engine() execution_client.ExecutionEngine {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.engine
}

// GetEth1Hash returns the cached execution hash of a beacon root, zero on a miss.
func (f *ForkChoiceStore) GetEth1Hash(eth2Root common.Hash) common.Hash {
	f.mu.RLock()
	defer f.mu.RUnlock()
	ret, _ := f.eth2Roots.Get(eth2Root)
	return ret
}

// GetFinalizedExecutionHash returns the EL block hash for a finalized/justified checkpoint.
// For Gloas+ blocks, uses parent_block_hash from the bid instead of the payload header hash.
func (f *ForkChoiceStore) GetFinalizedExecutionHash(eth2Root common.Hash) common.Hash {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.finalizedExecutionHashLocked(eth2Root)
}

func (f *ForkChoiceStore) finalizedExecutionHashLocked(eth2Root common.Hash) common.Hash {
	if bid := f.executionPayloadBid(eth2Root); bid != nil {
		return bid.ParentBlockHash
	}
	ret, _ := f.eth2Roots.Get(eth2Root)
	return ret
}

// AnchorSlot returns the slot of the anchor state.
func (f *ForkChoiceStore) AnchorSlot() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.forkGraph.AnchorSlot()
}

// AnchorRoot returns the block root of the anchor state. [New in Gloas:EIP7732]
func (f *ForkChoiceStore) AnchorRoot() common.Hash {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.forkGraph.AnchorRoot()
}

func (f *ForkChoiceStore) AnchorExecutionPayloadBuilderIndex() (uint64, bool) {
	if f.anchorExecutionPayloadBid == nil {
		return 0, false
	}
	return f.anchorExecutionPayloadBid.BuilderIndex, true
}

// copyCurrentStateLocked copies the current state of blockRoot into reuse, overwriting it, or into a new state when
// reuse is nil or has another config.
func (f *ForkChoiceStore) copyCurrentStateLocked(blockRoot common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, bool, error) {
	current := f.forkGraph.CurrentStateLocked(blockRoot)
	if current == nil {
		return nil, false, nil
	}
	start := time.Now()
	defer currentStateCopy.ObserveDuration(start)
	copied := reuse
	if copied == nil || copied.BeaconConfig() != current.BeaconConfig() || copied.Version() != current.Version() {
		// A recycled destination from a different fork keeps that fork's gated fields
		// (and, for Phase0, cached hashes CopyInto skips), so CopyInto would not
		// reproduce a fresh copy. Allocate one at the current fork version instead.
		copied = state.New(current.BeaconConfig())
	}
	var err error
	if total, ok := f.cachedTotalActiveBalance(blockRoot); ok {
		err = current.CopyIntoWithTotalActiveBalance(copied, total)
	} else {
		err = current.CopyInto(copied)
	}
	if err != nil {
		return nil, true, err
	}
	return copied, true, nil
}

func (f *ForkChoiceStore) cachedTotalActiveBalance(blockRoot common.Hash) (uint64, bool) {
	if f.totalActiveBalances == nil {
		return 0, false
	}
	return f.totalActiveBalances.Get(blockRoot)
}

func (f *ForkChoiceStore) copyCurrentState(blockRoot common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.copyCurrentStateLocked(blockRoot, reuse)
}

func (f *ForkChoiceStore) copyStateAtBlockRootLocked(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	copied, current, err := f.copyCurrentStateLocked(blockRoot, nil)
	if current || err != nil {
		return copied, err
	}
	return f.forkGraph.ReplayState(blockRoot)
}

func (f *ForkChoiceStore) getStateLocked(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	if current := f.forkGraph.CurrentStateLocked(blockRoot); current != nil {
		return current, nil
	}
	return f.forkGraph.ReplayState(blockRoot)
}

func (f *ForkChoiceStore) GetStateAtBlockRoot(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	copied, current, err := f.copyCurrentState(blockRoot, nil)
	if current || err != nil {
		return copied, err
	}
	return f.forkGraph.ReplayState(blockRoot)
}

type ownedStateReplayer interface {
	ReplayStateWithOwnership(common.Hash) (*state.CachingBeaconState, bool, error)
}

// GetOwnedStateAtBlockRoot is GetStateAtBlockRoot, but it also copies an aliased replay. A non-nil reuse is a state
// no one else references; a copy of the current state may be written into it.
func (f *ForkChoiceStore) GetOwnedStateAtBlockRoot(blockRoot common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	copied, current, err := f.copyCurrentState(blockRoot, reuse)
	if current || err != nil {
		return copied, err
	}
	var replayed *state.CachingBeaconState
	owned := false
	if replayer, ok := f.forkGraph.(ownedStateReplayer); ok {
		replayed, owned, err = replayer.ReplayStateWithOwnership(blockRoot)
	} else {
		replayed, err = f.forkGraph.ReplayState(blockRoot)
	}
	if replayed == nil || err != nil {
		return replayed, err
	}
	if owned {
		return replayed, nil
	}
	return replayed.Copy()
}

// GetPooledStateAtBlockRoot is GetStateAtBlockRoot, but it copies a current state into a
// destination from copyDestinations. The caller must not keep the state, and calls release once
// done. A state of a non-current root is replayed as in GetStateAtBlockRoot, and its release does
// nothing.
func (f *ForkChoiceStore) GetPooledStateAtBlockRoot(blockRoot common.Hash) (st *state.CachingBeaconState, release func(), err error) {
	f.mu.RLock()
	copied, current, err := f.copyCurrentStatePooledLocked(blockRoot)
	f.mu.RUnlock()
	if !current {
		st, err = f.forkGraph.ReplayState(blockRoot)
		return st, func() {}, err
	}
	if err != nil {
		return nil, func() {}, err
	}
	return copied, func() { f.putCopyDestination(copied) }, nil
}

func (f *ForkChoiceStore) ViewStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error {
	f.mu.RLock()
	if current := f.forkGraph.CurrentStateLocked(blockRoot); current != nil {
		defer f.mu.RUnlock()
		return fn(current)
	}
	f.mu.RUnlock()
	blockState, err := f.forkGraph.ReplayState(blockRoot)
	if err != nil {
		return err
	}
	if blockState == nil {
		return fmt.Errorf("block state not found for root %v", blockRoot)
	}
	return fn(blockState)
}

func (f *ForkChoiceStore) ViewCurrentStateAtBlockRoot(blockRoot common.Hash, fn func(*state.CachingBeaconState) error) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	current := f.forkGraph.CurrentStateLocked(blockRoot)
	if current == nil {
		return nil
	}
	return fn(current)
}

func (f *ForkChoiceStore) PreverifiedValidator(blockRoot common.Hash) uint64 {
	if ret, ok := f.preverifiedSizes.Get(blockRoot); ok {
		return ret.validatorLength
	}
	return 0
}

func (f *ForkChoiceStore) PreverifiedHistoricalRoots(blockRoot common.Hash) uint64 {
	if ret, ok := f.preverifiedSizes.Get(blockRoot); ok {
		return ret.historicalRootsLength
	}
	return 0
}

func (f *ForkChoiceStore) PreverifiedHistoricalSummaries(blockRoot common.Hash) uint64 {
	if ret, ok := f.preverifiedSizes.Get(blockRoot); ok {
		return ret.historicalSummariesLength
	}
	return 0
}

func (f *ForkChoiceStore) GetFinalityCheckpoints(blockRoot common.Hash) (solid.Checkpoint, solid.Checkpoint, solid.Checkpoint, bool) {
	ret, ok := f.finalityCheckpoints.Get(blockRoot)
	if !ok && blockRoot == f.forkGraph.AnchorRoot() {
		ret, ok = f.anchorFinality, true
	}
	return ret.finalizedCheckpoint, ret.currentJustifiedCheckpoint, ret.previousJustifiedCheckpoint, ok
}

func (f *ForkChoiceStore) GetSyncCommittees(period uint64) (*solid.SyncCommittee, *solid.SyncCommittee, bool) {
	return f.forkGraph.GetSyncCommittees(period)
}

func (f *ForkChoiceStore) BlockRewards(root common.Hash) (*eth2.BlockRewardsCollector, bool) {
	return f.forkGraph.GetBlockRewards(root)
}

func (f *ForkChoiceStore) TotalActiveBalance(root common.Hash) (uint64, bool) {
	return f.totalActiveBalances.Get(root)
}

func (f *ForkChoiceStore) LowestAvailableSlot() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.forkGraph.LowestAvailableSlot()
}

func (f *ForkChoiceStore) RandaoMix(blockRoot common.Hash, epoch uint64) (common.Hash, bool) {
	var candidate common.Hash
	found := false
	for root := blockRoot; ; {
		h, ok := f.forkGraph.GetHeader(root)
		if !ok {
			return common.Hash{}, false
		}
		headerEpoch := h.Slot / f.beaconCfg.SlotsPerEpoch
		if root == blockRoot && (epoch > headerEpoch || headerEpoch-epoch >= f.beaconCfg.EpochsPerHistoricalVector) {
			return common.Hash{}, false
		}
		// A delta hit still needs a cached vector further back in the walk, so availability follows the vector cache.
		if mixes, ok := f.randaoMixesLists.Get(root); ok {
			if !found {
				index := min(epoch, headerEpoch) % f.beaconCfg.EpochsPerHistoricalVector
				candidate = common.Hash(mixes[index*length.Hash:])
			}
			return candidate, true
		}
		delta, ok := f.randaoDeltas.Get(root)
		if !ok {
			return common.Hash{}, false
		}
		if !found && delta.epoch <= epoch {
			candidate, found = delta.delta, true
		}
		root = h.ParentRoot
	}
}

func (f *ForkChoiceStore) Participation(epoch uint64) (*solid.ParticipationBitList, bool) {
	return f.participation.Get(epoch)
}

func (f *ForkChoiceStore) ForkNodes() []ForkNode {
	trackGloasWeights := f.trackGloasWeights()
	if trackGloasWeights {
		_, _, _ = f.GetHeadNode()
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	weights := f.weights
	if trackGloasWeights {
		weights = f.gloasWeightTree.snapshotWeights()
	}
	forkNodes := make([]ForkNode, 0, len(weights))
	for blockRoot, weight := range weights {
		header, has := f.forkGraph.GetHeader(blockRoot)
		if !has {
			continue
		}
		justifiedCheckpoint, hasJustified := f.forkGraph.GetCurrentJustifiedCheckpoint(blockRoot)
		finalizedCheckpoint, hasFinalized := f.forkGraph.GetFinalizedCheckpoint(blockRoot)
		if !hasJustified || !hasFinalized {
			if blockRoot != f.forkGraph.AnchorRoot() || blockRoot != f.JustifiedCheckpoint().Root {
				continue
			}
			justifiedCheckpoint, finalizedCheckpoint = f.JustifiedCheckpoint(), f.FinalizedCheckpoint()
		}
		blockHash, isGloas := f.executionHead(ForkChoiceNode{Root: blockRoot, PayloadStatus: cltypes.PayloadStatusFull})
		if !isGloas {
			blockHash, _ = f.eth2Roots.Get(blockRoot)
		}

		forkNodes = append(forkNodes, ForkNode{
			Weight:         weight,
			BlockRoot:      blockRoot,
			ParentRoot:     header.ParentRoot,
			JustifiedEpoch: justifiedCheckpoint.Epoch,
			FinalizedEpoch: finalizedCheckpoint.Epoch,
			Slot:           header.Slot,
			ExecutionBlock: blockHash,
		})
	}
	slices.SortFunc(forkNodes, func(a, b ForkNode) int {
		return cmp.Compare(a.Slot, b.Slot)
	})
	f.setValidity(forkNodes)
	// A prune does not hold f.mu, and the validity of a block that it removed in the meantime can be wrong.
	return slices.DeleteFunc(forkNodes, func(node ForkNode) bool {
		_, has := f.forkGraph.GetHeader(node.BlockRoot)
		return !has
	})
}

// setValidity sets the validity of each node's own payload, as the Beacon API names it. A Gloas block without
// an envelope has no payload to check yet, so it has the validity of the chain it builds on.
func (f *ForkChoiceStore) setValidity(forkNodes []ForkNode) {
	// A block that builds on an invalid block is invalid too. Not every ancestor is exported, so this walks
	// the whole chain of each node and checks each block once.
	invalid := make(map[common.Hash]bool)
	type chainBlock struct {
		root common.Hash
		slot uint64
	}
	var unchecked []chainBlock
	for i := range forkNodes {
		node := &forkNodes[i]
		// Another block of the slot can have the same bid, so look for this block's own envelope.
		hasEnvelope := f.HasEnvelope(node.BlockRoot)
		// An envelope that gets INVALID before it is stored is never stored, but its payload is marked unavailable. An
		// answer without a status sets the same mark, in Gloas only for a stored envelope.
		rejected := !hasEnvelope && f.forkGraph.IsPayloadUnavailable(node.BlockRoot) && f.executionPayloadBid(node.BlockRoot) != nil
		// OnBlock can publish an INVALID verdict without f.mu, and the block is not optimistic from then on.
		// Read this before the walk, so that a node is not valid between its optimistic and its invalid state.
		optimistic := f.IsRootOptimistic(node.BlockRoot) || f.ownEnvelopeOptimistic(node.BlockRoot, node.ExecutionBlock, hasEnvelope)
		root := node.BlockRoot
		for {
			if _, checked := invalid[root]; checked {
				break
			}
			header, has := f.forkGraph.GetHeader(root)
			if !has {
				break
			}
			unchecked = append(unchecked, chainBlock{root, header.Slot})
			root = header.ParentRoot
		}
		chainInvalid := invalid[root]
		for _, block := range slices.Backward(unchecked) {
			chainInvalid = chainInvalid || f.nodeInvalid(block.root, block.slot)
			invalid[block.root] = chainInvalid
		}
		unchecked = unchecked[:0]

		switch {
		case chainInvalid, rejected, hasEnvelope && f.fullPayloadInvalid(node.BlockRoot):
			// The block's own rejected payload is not recorded for its children: they can build on EMPTY.
			node.Validity = "invalid"
		case optimistic:
			node.Validity = "optimistic"
		default:
			node.Validity = "valid"
		}
	}
}

// ownEnvelopeOptimistic reports whether the payload of the block's own envelope has no verdict yet. The execution client
// can answer before the envelope is stored, so a block without a stored envelope can also have an optimistic payload.
func (f *ForkChoiceStore) ownEnvelopeOptimistic(root, executionHash common.Hash, hasEnvelope bool) bool {
	entry, optimistic := f.optimisticPayloads.Load(executionHash)
	return optimistic && (hasEnvelope || entry.(*optimisticPayload).roots[root] != payloadInBeaconBlock)
}

// nodeInvalid reports whether a block and all its children are invalid. It does not look at the older ancestors,
// or at the block's own payload in Gloas.
func (f *ForkChoiceStore) nodeInvalid(root common.Hash, slot uint64) bool {
	if f.cutOffByInvalidation(root) {
		return true
	}
	if bid := f.executionPayloadBid(root); bid != nil {
		return f.executionHashMarkedInvalid(bid.ParentBlockHash)
	}
	// A prune can remove a Gloas block and its bid during the walk. The checks below would find its own payload.
	if f.computeEpochAtSlot(slot) >= f.beaconCfg.GloasForkEpoch {
		return false
	}
	if f.payloadExecutionHashInvalidated(root) {
		return true
	}
	// The checkpoint anchor has no stored block.
	block, ok := f.forkGraph.GetBlock(root)
	if !ok || block == nil || !hasInlinePayload(block) {
		return false
	}
	// OnBlock publishes the verdict of the root before the one of the hash.
	if f.rootMarkedInvalid(root) {
		return true
	}
	// The parent block can be pruned, so its header does not lead to its verdict anymore.
	parentHash := block.Block.Body.ExecutionPayload.ParentHash
	return parentHash != (common.Hash{}) && f.executionHashMarkedInvalid(parentHash)
}

func (f *ForkChoiceStore) Synced() bool {
	return f.synced.Load()
}

func (f *ForkChoiceStore) SetSynced(s bool) {
	f.synced.Store(s)
}

func (f *ForkChoiceStore) GetLightClientBootstrap(blockRoot common.Hash) (*cltypes.LightClientBootstrap, bool) {
	return f.forkGraph.GetLightClientBootstrap(blockRoot)
}

// NewestLightClientFinalityUpdate returns the newest light client update that has finality.
func (f *ForkChoiceStore) NewestLightClientFinalityUpdate() *cltypes.LightClientUpdate {
	return f.forkGraph.NewestLightClientFinalityUpdate()
}

func (f *ForkChoiceStore) NewestLightClientUpdate() *cltypes.LightClientUpdate {
	return f.forkGraph.NewestLightClientUpdate()
}

// GetLightClientUpdates returns the best update of each sync committee period in [startPeriod, endPeriod) on the
// canonical chain, nil for a period without one: the better of the update finalization settled for the period and the
// best candidate on the selected head's chain (a period finalization settled only in part can still have candidates).
// Without a selected head, only settled updates are returned. The whole range is read against one head.
func (f *ForkChoiceStore) GetLightClientUpdates(startPeriod, endPeriod uint64) []*cltypes.LightClientUpdate {
	var head common.Hash
	if node := f.selectedHead.Load(); node != nil {
		head = node.Root
	}
	return f.forkGraph.GetLightClientUpdates(startPeriod, endPeriod, head)
}

func (f *ForkChoiceStore) GetHeader(blockRoot common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	return f.forkGraph.GetHeader(blockRoot)
}

func (f *ForkChoiceStore) GetBlock(blockRoot common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return f.forkGraph.GetBlock(blockRoot)
}

func (f *ForkChoiceStore) HasBlockChildAtOrAfter(blockRoot common.Hash, slot uint64) bool {
	return f.forkGraph.HasBlockChildAtOrAfter(blockRoot, slot)
}

func (f *ForkChoiceStore) HasBlockEquivocation(slot, proposerIndex uint64, exceptRoot common.Hash) bool {
	return f.forkGraph.HasBlockEquivocation(slot, proposerIndex, exceptRoot)
}

// HasEnvelope delegates to forkGraph.HasEnvelope.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) HasEnvelope(blockRoot common.Hash) bool {
	return f.forkGraph.HasEnvelope(blockRoot)
}

// RejectEnvelope rejects this beacon root's envelope without invalidating its execution hash.
// Sibling roots can reference the same execution block with different blob commitments.
func (f *ForkChoiceStore) RejectEnvelope(blockRoot common.Hash) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rejectEnvelopeLocked(blockRoot)
}

func (f *ForkChoiceStore) rejectEnvelopeLocked(blockRoot common.Hash) {
	if f.IsEnvelopeRejected(blockRoot) || !f.forkGraph.RejectEnvelope(blockRoot) {
		return
	}
	if bid := f.anchorExecutionPayloadBid; bid != nil && blockRoot == f.forkGraph.AnchorRoot() {
		f.eth2Roots.Add(blockRoot, bid.ParentBlockHash)
	}
	if f.verifiedExecutionPayload != nil {
		f.verifiedExecutionPayload.Remove(blockRoot)
	}
	if f.payloadStatusByRoot != nil {
		f.payloadStatusByRoot.Remove(blockRoot)
	}
	if f.pendingEnvelopes != nil {
		if envelope, ok := f.pendingEnvelopes.Peek(blockRoot); ok {
			f.forgetPendingEnvelopeArrival(envelope)
			f.pendingEnvelopes.Remove(blockRoot)
		}
	}
	if f.pendingLocalSelfBuildEnvelopes != nil {
		f.pendingLocalSelfBuildEnvelopes.Remove(blockRoot)
	}
	if f.gossipEnvelopes != nil {
		f.gossipEnvelopes.Remove(blockRoot)
	}
	f.dataAvailableEnvelopeRetryMu.Lock()
	if f.dataAvailableEnvelopeRetryAt != nil {
		f.dataAvailableEnvelopeRetryAt.Remove(blockRoot)
	}
	f.dataAvailableEnvelopeRetryMu.Unlock()
	f.invalidateCachedHead()
	f.selectedHead.Store(nil)
}

func (f *ForkChoiceStore) IsEnvelopeRejected(blockRoot common.Hash) bool {
	return f.forkGraph != nil && f.forkGraph.IsEnvelopeRejected(blockRoot)
}

func (f *ForkChoiceStore) IsBlockInvalid(blockRoot common.Hash) bool {
	return f.forkGraph.IsBlockInvalid(blockRoot)
}

func (f *ForkChoiceStore) FailedStateTransition(blockRoot common.Hash) bool {
	return f.forkGraph.FailedStateTransition(blockRoot)
}

func (f *ForkChoiceStore) IsPayloadProcessed(blockRoot common.Hash) bool {
	// eth2Roots evicts much earlier than verifiedExecutionPayloadHashes.
	executionBlockHash, ok := f.verifiedExecutionPayloadHashes.Get(blockRoot)
	if !ok {
		executionBlockHash = f.GetEth1Hash(blockRoot)
	}
	if status, seen := f.GetRecentExecutionPayloadStatus(executionBlockHash); seen &&
		(status == execution_client.PayloadStatusValidated || status == execution_client.PayloadStatusInvalidated) {
		return true
	}
	if status, seen := f.GetRecentExecutionPayloadStatusByRoot(blockRoot); seen && status == execution_client.PayloadStatusInvalidated {
		return true
	}
	f.mu.RLock()
	for root := range f.executionPayloadRoots[executionBlockHash] {
		if f.verifiedExecutionPayload.Contains(root) {
			f.mu.RUnlock()
			return true
		}
	}
	f.mu.RUnlock()
	return f.forkGraph.IsPayloadProcessed(blockRoot)
}

// IsPayloadVerified returns whether the execution payload for the beacon block root
// has been accepted by the execution layer.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) IsPayloadVerified(blockRoot common.Hash) bool {
	if f.forkGraph == nil {
		return false
	}
	verified, accepted := f.forkGraph.PayloadAccepted(blockRoot)
	if !accepted || !verified {
		return false
	}
	return f.forkGraph.HasEnvelope(blockRoot) && !f.payloadExecutionHashInvalidated(blockRoot)
}

func (f *ForkChoiceStore) fullPayloadInvalid(root common.Hash) bool {
	return f.IsEnvelopeRejected(root) || f.forkGraph.IsBlockInvalid(root) || f.payloadExecutionHashInvalidated(root)
}

func (f *ForkChoiceStore) payloadExecutionHashInvalidated(blockRoot common.Hash) bool {
	var executionBlockHash common.Hash
	var ok bool
	if f.verifiedExecutionPayloadHashes != nil {
		executionBlockHash, ok = f.verifiedExecutionPayloadHashes.Peek(blockRoot)
	}
	if !ok && f.forkGraph != nil {
		if bid := f.executionPayloadBid(blockRoot); bid != nil {
			executionBlockHash, ok = bid.BlockHash, true
		} else if block, retained := f.forkGraph.GetBlock(blockRoot); retained && block != nil && block.Block != nil && block.Block.Body != nil && block.Block.Body.ExecutionPayload != nil {
			executionBlockHash, ok = block.Block.Body.ExecutionPayload.BlockHash, true
		}
	}
	if !ok && f.eth2Roots != nil {
		executionBlockHash, ok = f.eth2Roots.Peek(blockRoot)
	}
	if !ok {
		return false
	}
	if _, invalidated := f.invalidatedExecutionPayloads.Load(executionBlockHash); invalidated {
		return true
	}
	if f.executionPayloadStatus == nil {
		return false
	}
	status, ok := f.executionPayloadStatus.Peek(executionBlockHash)
	return ok && status == execution_client.PayloadStatusInvalidated
}

func (f *ForkChoiceStore) trackExecutionPayloadRootLocked(blockRoot, executionBlockHash common.Hash) {
	if f.executionPayloadRoots == nil {
		f.executionPayloadRoots = make(map[common.Hash]map[common.Hash]struct{})
	}
	if f.verifiedExecutionPayloadHashes != nil {
		if previousHash, ok := f.verifiedExecutionPayloadHashes.Get(blockRoot); ok && previousHash != executionBlockHash {
			f.untrackExecutionPayloadRootLocked(blockRoot, previousHash)
		}
	}
	roots := f.executionPayloadRoots[executionBlockHash]
	if roots == nil {
		roots = make(map[common.Hash]struct{})
		f.executionPayloadRoots[executionBlockHash] = roots
	}
	roots[blockRoot] = struct{}{}
	if f.verifiedExecutionPayloadHashes != nil {
		f.verifiedExecutionPayloadHashes.Add(blockRoot, executionBlockHash)
	}
	if f.eth2Roots != nil {
		f.eth2Roots.Add(blockRoot, executionBlockHash)
	}
}

func (f *ForkChoiceStore) newVerifiedExecutionPayloadHashes(size int) (*lru.Cache[common.Hash, common.Hash], error) {
	return lru.NewWithEvict(size, func(blockRoot, executionBlockHash common.Hash) {
		f.verifiedExecutionPayload.Remove(blockRoot)
		f.untrackExecutionPayloadRootLocked(blockRoot, executionBlockHash)
	})
}

func (f *ForkChoiceStore) untrackExecutionPayloadRootLocked(blockRoot, executionBlockHash common.Hash) {
	roots := f.executionPayloadRoots[executionBlockHash]
	delete(roots, blockRoot)
	if len(roots) != 0 {
		return
	}
	delete(f.executionPayloadRoots, executionBlockHash)
	if link, invalid := f.invalidatedExecutionPayloads.Load(executionBlockHash); !invalid || link != nil {
		return
	}
	if retained, _ := f.retainedInlineRoots(map[common.Hash]struct{}{executionBlockHash: {}}); len(retained) != 0 {
		return
	}
	f.invalidatedExecutionPayloads.CompareAndDelete(executionBlockHash, nil)
}

func (f *ForkChoiceStore) MarkPayloadVerified(blockRoot common.Hash, executionBlockHash common.Hash) {
	f.MarkPayloadStatus(blockRoot, executionBlockHash, execution_client.PayloadStatusValidated)
}

func (f *ForkChoiceStore) MarkPayloadStatus(blockRoot common.Hash, executionBlockHash common.Hash, status execution_client.PayloadStatus) execution_client.PayloadStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.markPayloadStatusLocked(blockRoot, executionBlockHash, status)
}

type retainedBlockGuard interface {
	WithRetainedBlock(common.Hash, func(func(common.Hash) bool)) bool
	IsBlockRetained(common.Hash) bool
}

func (f *ForkChoiceStore) withRetainedBlock(root common.Hash, fn func()) {
	if guard, ok := f.forkGraph.(retainedBlockGuard); ok {
		guard.WithRetainedBlock(root, func(func(common.Hash) bool) { fn() })
		return
	}
	fn()
}

func (f *ForkChoiceStore) markPayloadStatusIfRetainedLocked(
	blockRoot common.Hash,
	executionBlockHash common.Hash,
	status execution_client.PayloadStatus,
	location payloadSource,
) (execution_client.PayloadStatus, bool) {
	if f.IsEnvelopeRejected(blockRoot) {
		return execution_client.PayloadStatusNone, false
	}
	guard, ok := f.forkGraph.(retainedBlockGuard)
	if !ok {
		return f.markPayloadStatus(blockRoot, executionBlockHash, status, nil, location), true
	}
	effective := status
	retained := guard.WithRetainedBlock(blockRoot, func(isRetained func(common.Hash) bool) {
		effective = f.markPayloadStatus(blockRoot, executionBlockHash, status, isRetained, location)
	})
	return effective, retained
}

// cacheExecutionPayloadGasLimit skips a payload whose envelope is not stored yet: a bid can only build on a stored payload.
func (f *ForkChoiceStore) cacheExecutionPayloadGasLimit(blockRoot common.Hash, payload *cltypes.Eth1Block) {
	if f.executionPayloadGasLimit != nil && f.forkGraph.HasEnvelope(blockRoot) {
		f.executionPayloadGasLimit.Add(payload.BlockHash, payload.GasLimit)
	}
}

func (f *ForkChoiceStore) MarkPayloadInvalid(blockRoot common.Hash, executionBlockHash common.Hash) {
	f.MarkPayloadStatus(blockRoot, executionBlockHash, execution_client.PayloadStatusInvalidated)
}

func (f *ForkChoiceStore) OnHeadPayloadValidated(headRoot, executionHead common.Hash) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if headRoot == f.validatedHead {
		return
	}
	if bid := f.executionPayloadBid(headRoot); bid != nil {
		if executionHead == bid.BlockHash || executionHead == bid.ParentBlockHash {
			f.validateAncestorsLocked(headRoot)
		}
		return
	}
	head, ok := f.forkGraph.GetBlock(headRoot)
	if !ok || head == nil || head.Block.Body.ExecutionPayload == nil || head.Block.Body.ExecutionPayload.BlockHash != executionHead {
		return
	}
	// A VALID answer for a head the store holds as INVALIDATED contradicts it, so it is not acted on.
	if status, _ := f.payloadStatusAuthority(headRoot); status == execution_client.PayloadStatusInvalidated {
		return
	}
	f.optimisticStore.ValidateChain(headRoot)
	f.validateOptimisticPayloadChainLocked(head.Block.Body.ExecutionPayload)
	f.validateAncestorsLocked(headRoot)
}

// A block with a cached VALID verdict can still have optimistic ancestors.
func (f *ForkChoiceStore) validateAncestorsLocked(head common.Hash) {
	validatedRoot := f.validatedHead
	validated, hasValidated := f.forkGraph.GetBlock(validatedRoot)
	finalized, _ := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	for root := head; ; {
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil {
			break
		}
		for hasValidated && validated.Block.Slot > block.Block.Slot {
			validatedRoot = validated.Block.ParentRoot
			validated, hasValidated = f.forkGraph.GetBlock(validatedRoot)
		}
		if hasValidated && root == validatedRoot {
			break
		}
		if root == finalized.Root {
			f.verifiedFinalizedSlot.Store(block.Block.Slot)
		}
		if payload := block.Block.Body.ExecutionPayload; payload != nil {
			f.validateInlinePayloadLocked(root, payload.BlockHash)
		}
		root = block.Block.ParentRoot
	}
	f.validatedHead = head
	f.advanceVerifiedFinalizedSlotLocked()
}

func (f *ForkChoiceStore) advanceVerifiedFinalizedSlotLocked() {
	finalized, _ := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	for root := finalized.Root; ; {
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil || block.Block.Slot <= f.verifiedFinalizedSlot.Load() {
			return
		}
		status, _ := f.payloadStatusAuthority(root)
		beforeMerge := block.Version() < clparams.GloasVersion && !hasInlinePayload(block)
		if status == execution_client.PayloadStatusValidated || beforeMerge {
			f.verifiedFinalizedSlot.Store(block.Block.Slot)
			return
		}
		root = block.Block.ParentRoot
	}
}

func hasInlinePayload(block *cltypes.SignedBeaconBlock) bool {
	payload := block.Block.Body.ExecutionPayload
	return payload != nil && payload.BlockHash != (common.Hash{})
}

func (f *ForkChoiceStore) validateInlinePayloadLocked(root, executionBlockHash common.Hash) {
	switch status, _ := f.payloadStatusAuthority(root); status {
	case execution_client.PayloadStatusNotValidated:
		f.markPayloadStatusIfRetainedLocked(root, executionBlockHash, execution_client.PayloadStatusValidated, payloadInBeaconBlock)
	case execution_client.PayloadStatusNone:
		f.withRetainedBlock(root, func() { f.forkGraph.MarkPayloadAccepted(root, true) })
	}
	f.resolveOptimisticPayloadLocked(executionBlockHash, execution_client.PayloadStatusValidated)
}

func (f *ForkChoiceStore) markPayloadStatusLocked(blockRoot common.Hash, executionBlockHash common.Hash, status execution_client.PayloadStatus) execution_client.PayloadStatus {
	return f.markPayloadStatus(blockRoot, executionBlockHash, status, nil, payloadInBeaconBlock)
}

func (f *ForkChoiceStore) markPayloadStatus(
	blockRoot common.Hash,
	executionBlockHash common.Hash,
	status execution_client.PayloadStatus,
	isRetained func(common.Hash) bool,
	location payloadSource,
) execution_client.PayloadStatus {
	if f.IsEnvelopeRejected(blockRoot) {
		return execution_client.PayloadStatusNone
	}
	f.trackExecutionPayloadRootLocked(blockRoot, executionBlockHash)
	effective := status
	if _, invalidated := f.invalidatedExecutionPayloads.Load(executionBlockHash); invalidated {
		effective = execution_client.PayloadStatusInvalidated
	}
	if f.executionPayloadStatus != nil {
		if executionStatus, ok := f.executionPayloadStatus.Get(executionBlockHash); ok && executionStatus == execution_client.PayloadStatusInvalidated {
			effective = execution_client.PayloadStatusInvalidated
		}
	}
	current, known := f.payloadStatusAuthorityWithRetention(blockRoot, isRetained != nil)
	if known {
		switch current {
		case execution_client.PayloadStatusInvalidated:
			effective = execution_client.PayloadStatusInvalidated
		case execution_client.PayloadStatusValidated:
			if effective != execution_client.PayloadStatusInvalidated {
				effective = execution_client.PayloadStatusValidated
			}
		case execution_client.PayloadStatusNotValidated:
			if effective == execution_client.PayloadStatusNone {
				effective = execution_client.PayloadStatusNotValidated
			}
		}
	}
	if effective == execution_client.PayloadStatusInvalidated {
		_, alreadyInvalid := f.invalidatedExecutionPayloads.LoadOrStore(executionBlockHash, nil)
		for root := range f.executionPayloadRoots[executionBlockHash] {
			if root != blockRoot {
				f.invalidateRootLocked(root, isRetained, location)
			}
		}
		if !alreadyInvalid {
			f.invalidateInlineBlocksLocked(map[common.Hash]struct{}{executionBlockHash: {}}, isRetained)
		}
	}
	if f.verifiedExecutionPayload != nil {
		if effective == execution_client.PayloadStatusValidated {
			f.verifiedExecutionPayload.Add(blockRoot, struct{}{})
		} else {
			f.verifiedExecutionPayload.Remove(blockRoot)
		}
	}
	if f.eth2Roots != nil {
		f.eth2Roots.Add(blockRoot, executionBlockHash)
	}
	if f.verifiedExecutionPayloadHashes != nil {
		f.verifiedExecutionPayloadHashes.Add(blockRoot, executionBlockHash)
	}
	if f.executionPayloadStatus != nil {
		f.executionPayloadStatus.Add(executionBlockHash, effective)
	}
	if f.payloadStatusByRoot != nil {
		f.payloadStatusByRoot.Add(blockRoot, effective)
	}
	if f.forkGraph != nil {
		switch effective {
		case execution_client.PayloadStatusNone:
			f.forkGraph.ClearPayloadAccepted(blockRoot)
			f.forkGraph.MarkPayloadUnavailable(blockRoot)
		case execution_client.PayloadStatusNotValidated:
			f.forkGraph.MarkPayloadAvailable(blockRoot)
			f.forkGraph.MarkPayloadAccepted(blockRoot, false)
		case execution_client.PayloadStatusValidated:
			f.forkGraph.MarkPayloadAvailable(blockRoot)
			f.forkGraph.MarkPayloadAccepted(blockRoot, true)
		case execution_client.PayloadStatusInvalidated:
			f.invalidatePayloadRoot(blockRoot, location)
		}
	}
	if !known || current != effective {
		f.invalidateCachedHead()
		// The decision can rule out the published variant; get_head publishes again.
		f.selectedHead.Store(nil)
	}
	return effective
}

// invalidateRootLocked applies an INVALID verdict to a block that shares the invalid payload.
// isRetained is nil unless the caller already holds the retained block guard.
func (f *ForkChoiceStore) invalidateRootLocked(root common.Hash, isRetained func(common.Hash) bool, location payloadSource) {
	invalidate := func() {
		if f.verifiedExecutionPayload != nil {
			f.verifiedExecutionPayload.Remove(root)
		}
		if f.payloadStatusByRoot != nil {
			f.payloadStatusByRoot.Add(root, execution_client.PayloadStatusInvalidated)
		}
		if f.forkGraph != nil {
			f.invalidatePayloadRoot(root, location)
		}
	}
	if isRetained != nil {
		if isRetained(root) {
			invalidate()
		}
	} else {
		f.withRetainedBlock(root, invalidate)
	}
}

// retainedInlineRoots returns the retained blocks that carry one of the payloads in their body and the lowest slot
// among them. Each call walks all retained blocks.
func (f *ForkChoiceStore) retainedInlineRoots(hashes map[common.Hash]struct{}) (roots []common.Hash, lowestSlot uint64) {
	if f.forkGraph == nil || len(hashes) == 0 {
		return nil, 0
	}
	f.forkGraph.RangeRetainedBlocks(func(root common.Hash, block *cltypes.BeaconBlock) {
		if payload := block.Body.ExecutionPayload; payload != nil {
			if _, match := hashes[payload.BlockHash]; match {
				if len(roots) == 0 || block.Slot < lowestSlot {
					lowestSlot = block.Slot
				}
				roots = append(roots, root)
			}
		}
	})
	return roots, lowestSlot
}

// invalidateInlineBlocksLocked invalidates every retained block that carries one of the payloads in its body,
// except blocks of the justified chain, because pre-Gloas head selection starts at the justified root.
// The caches can miss such a block. It walks all retained blocks, so callers batch the hashes of one payload chain.
func (f *ForkChoiceStore) invalidateInlineBlocksLocked(hashes map[common.Hash]struct{}, isRetained func(common.Hash) bool) {
	roots, lowestSlot := f.retainedInlineRoots(hashes)
	if len(roots) == 0 {
		return
	}
	justifiedChain := f.justifiedChainDownTo(lowestSlot)
	for _, root := range roots {
		if _, onJustifiedChain := justifiedChain[root]; !onJustifiedChain {
			f.invalidateRootLocked(root, isRetained, payloadInBeaconBlock)
		}
	}
	f.invalidateCachedHead()
	f.selectedHead.Store(nil)
}

// recordInvalidHashesLocked records the INVALID verdict for a whole payload chain before its roots are resolved
// one by one, so the retained blocks are walked once per chain and not once per payload.
func (f *ForkChoiceStore) recordInvalidHashesLocked(hashes []common.Hash) {
	recorded := make(map[common.Hash]struct{})
	for _, hash := range hashes {
		// Keep the link: with a nil link, evicting the last root of the hash walks all retained blocks again.
		link, _ := f.optimisticPayloads.Load(hash)
		if _, known := f.invalidatedExecutionPayloads.LoadOrStore(hash, link); !known {
			recorded[hash] = struct{}{}
		}
	}
	f.invalidateInlineBlocksLocked(recorded, nil)
}

func (f *ForkChoiceStore) invalidatePayloadRoot(root common.Hash, location payloadSource) {
	f.forkGraph.ClearPayloadAccepted(root)
	if location != payloadInBeaconBlock {
		f.forkGraph.MarkPayloadUnavailable(root)
	} else {
		f.forkGraph.MarkPayloadAvailable(root)
		f.forkGraph.MarkHeaderAsInvalid(root)
	}
}

// reachableFromSelectedHead reports whether get_head could reach child from root when root is
// the selected head: a child on the other payload variant counts only while that variant is not
// a candidate, that is, an unavailable FULL. Without a published head every child counts.
func (f *ForkChoiceStore) reachableFromSelectedHead(root, child common.Hash) bool {
	head := f.selectedHead.Load()
	if head == nil || head.Root != root || (head.PayloadStatus != cltypes.PayloadStatusEmpty && head.PayloadStatus != cltypes.PayloadStatusFull) {
		return true
	}
	block, ok := f.forkGraph.GetBlock(child)
	if !ok || block == nil || block.Block == nil || block.Version() < clparams.GloasVersion {
		return true
	}
	variant := f.getParentPayloadStatus(block.Block)
	return variant == head.PayloadStatus || (variant == cltypes.PayloadStatusFull && !f.isPayloadAvailable(root))
}

// cutOffByInvalidation reports whether root has no surviving fork-choice variant.
// A rejected Gloas payload excludes children that build on it; children that skip it can remain viable.
func (f *ForkChoiceStore) cutOffByInvalidation(root common.Hash) bool {
	block, ok := f.forkGraph.GetBlock(root)
	if !ok || block == nil || block.Block == nil {
		return false
	}
	if block.Version() < clparams.GloasVersion {
		return f.forkGraph.IsBlockInvalid(root)
	}
	if bid := block.Block.Body.GetSignedExecutionPayloadBid(); bid != nil && bid.Message != nil && f.executionHashMarkedInvalid(bid.Message.ParentBlockHash) {
		return true
	}
	parentRoot := block.Block.ParentRoot
	if !f.forkGraph.IsBlockInvalid(parentRoot) && !f.IsEnvelopeRejected(parentRoot) {
		return false
	}
	if parent, ok := f.forkGraph.GetBlock(parentRoot); ok && parent != nil && parent.Version() < clparams.GloasVersion {
		return true
	}
	return f.getParentPayloadStatus(block.Block) == cltypes.PayloadStatusFull
}

func (f *ForkChoiceStore) payloadStatusAuthority(blockRoot common.Hash) (execution_client.PayloadStatus, bool) {
	return f.payloadStatusAuthorityWithRetention(blockRoot, false)
}

func (f *ForkChoiceStore) payloadStatusAuthorityWithRetention(blockRoot common.Hash, retained bool) (execution_client.PayloadStatus, bool) {
	if f.forkGraph != nil {
		if guard, ok := f.forkGraph.(retainedBlockGuard); ok && !retained && !guard.IsBlockRetained(blockRoot) {
			return execution_client.PayloadStatusNone, false
		}
		if f.forkGraph.IsBlockInvalid(blockRoot) {
			return execution_client.PayloadStatusInvalidated, true
		}
		if verified, accepted := f.forkGraph.PayloadAccepted(blockRoot); accepted {
			if verified {
				return execution_client.PayloadStatusValidated, true
			}
			return execution_client.PayloadStatusNotValidated, true
		}
		if f.forkGraph.IsPayloadUnavailable(blockRoot) {
			return execution_client.PayloadStatusNone, true
		}
	}
	if f.payloadStatusByRoot != nil {
		return f.payloadStatusByRoot.Peek(blockRoot)
	}
	return execution_client.PayloadStatusNone, false
}

// ReadEnvelopeFromDisk delegates to forkGraph.ReadEnvelopeFromDisk.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) ReadEnvelopeFromDisk(blockRoot common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	return f.forkGraph.ReadEnvelopeFromDisk(blockRoot)
}

func (f *ForkChoiceStore) existingStateAtBlockRoot(blockRoot common.Hash) (*state.CachingBeaconState, error) {
	st, err := f.GetStateAtBlockRoot(blockRoot)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, fork_graph.ErrStateNotFound
	}
	return st, nil
}

func (f *ForkChoiceStore) GetBalances(blockRoot common.Hash) (solid.Uint64ListSSZ, error) {
	st, err := f.existingStateAtBlockRoot(blockRoot)
	if err != nil {
		return nil, err
	}
	return st.Balances(), nil
}

func (f *ForkChoiceStore) GetPreviousParticipationIndicies(blockRoot common.Hash) (*solid.ParticipationBitList, error) {
	header, ok := f.GetHeader(blockRoot)
	if !ok {
		return nil, nil
	}
	return f.forkGraph.GetPreviousParticipationIndicies(header.Slot / f.beaconCfg.SlotsPerEpoch)
}

func (f *ForkChoiceStore) GetValidatorSet(blockRoot common.Hash) (*solid.ValidatorSet, error) {
	st, err := f.existingStateAtBlockRoot(blockRoot)
	if err != nil {
		return nil, err
	}
	return st.ValidatorSet(), nil
}

func (f *ForkChoiceStore) GetCurrentParticipationIndicies(blockRoot common.Hash) (*solid.ParticipationBitList, error) {
	header, ok := f.GetHeader(blockRoot)
	if !ok {
		return nil, nil
	}
	return f.forkGraph.GetCurrentParticipationIndicies(header.Slot / f.beaconCfg.SlotsPerEpoch)
}

// IsRootOptimistic treats a Gloas beacon block as PENDING. Use IsNodeOptimistic for
// a specific payload variant, such as the FULL envelope or the selected head.
func (f *ForkChoiceStore) IsRootOptimistic(root common.Hash) bool {
	return f.IsNodeOptimistic(ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending})
}

// IsNodeOptimistic reports optimism for the node's execution head. In Gloas, FULL uses the
// block's own payload. EMPTY and PENDING use the parent execution hash from the bid.
// When the bid is unavailable, use the status tracked by beacon root.
func (f *ForkChoiceStore) IsNodeOptimistic(node ForkChoiceNode) bool {
	if f.forkGraph != nil {
		if hash, ok := f.executionHead(node); ok {
			_, optimistic := f.optimisticPayloads.Load(hash)
			return optimistic
		}
	}
	if f.optimisticStore == nil || !f.optimisticStore.IsOptimistic(node.Root) {
		return f.hasUnverifiedInlinePayload(node.Root)
	}
	if f.payloadStatusByRoot != nil {
		if status, known := f.payloadStatusByRoot.Get(node.Root); known {
			return status == execution_client.PayloadStatusNotValidated
		}
	}
	return true
}

func (f *ForkChoiceStore) hasUnverifiedInlinePayload(root common.Hash) bool {
	if f.forkGraph == nil {
		return false
	}
	status, _ := f.GetRecentExecutionPayloadStatusByRoot(root)
	if status == execution_client.PayloadStatusValidated || status == execution_client.PayloadStatusInvalidated {
		return false
	}
	block, ok := f.forkGraph.GetBlock(root)
	if ok && block != nil {
		return hasInlinePayload(block)
	}
	if f.db == nil || root == f.forkGraph.AnchorRoot() {
		return false
	}
	verifiedSlot := f.verifiedFinalizedSlot.Load()
	var slot *uint64
	var blockHash common.Hash
	err := f.db.View(kv.WithNonBlockingAcquire(context.Background()), func(tx kv.Tx) (err error) {
		if slot, err = beacon_indicies.ReadBlockSlotByBlockRoot(tx, root); err != nil {
			return err
		}
		blockHash, err = beacon_indicies.ReadExecutionBlockHash(tx, root)
		return err
	})
	if err != nil {
		return true
	}
	if status, ok := f.executionPayloadStatus.Peek(blockHash); ok && status == execution_client.PayloadStatusValidated {
		return false
	}
	return slot != nil && *slot > verifiedSlot && f.computeEpochAtSlot(*slot) < f.beaconCfg.GloasForkEpoch && blockHash != (common.Hash{})
}

func (f *ForkChoiceStore) IsHeadOptimistic() bool {
	epoch := f.ethClock.GetCurrentEpoch()
	if epoch < f.beaconCfg.BellatrixForkEpoch {
		return false
	}

	head := f.selectedHead.Load()
	if head == nil && epoch < f.beaconCfg.GloasForkEpoch {
		return f.IsRootOptimistic(f.syncedDataManager.HeadRoot())
	}
	_, optimistic := f.publishedHeadOptimism(head)
	return optimistic
}

// SelectedHeadOptimism reports whether the head at root is optimistic. Before Gloas
// the root identifies the payload. In Gloas the variant also matters, so ok is false
// when no published selection matches root.
func (f *ForkChoiceStore) SelectedHeadOptimism(root common.Hash) (optimistic, ok bool) {
	if f.computeEpochAtSlot(f.Slot()) < f.beaconCfg.GloasForkEpoch {
		return f.IsRootOptimistic(root), true
	}
	head, optimistic := f.publishedHeadOptimism(f.selectedHead.Load())
	if head == nil || head.Root != root {
		return false, false
	}
	return optimistic, true
}

func (f *ForkChoiceStore) publishedHeadOptimism(head *publishedHead) (*publishedHead, bool) {
	if head == nil {
		// A Gloas execution head depends on its payload variant. If fork choice is busy,
		// use the last published variant. Report optimism if it was cut off, lost its
		// FULL payload, or no head has been published yet.
		f.TryGetHeadNode()
		head = f.selectedHead.Load()
		if head == nil {
			head = f.lastPublishedHead.Load()
			if head == nil || f.cutOffByInvalidation(head.Root) {
				return head, true
			}
			if head.PayloadStatus == cltypes.PayloadStatusFull && !f.isPayloadAvailable(head.Root) {
				return head, true
			}
		}
	}
	return head, head.optimisticFallback || f.IsNodeOptimistic(head.ForkChoiceNode)
}

func (f *ForkChoiceStore) HasBeaconStateOnDisk(blockRoot common.Hash) bool {
	return f.forkGraph.HasBeaconStateOnDisk(blockRoot)
}

func (f *ForkChoiceStore) DumpBeaconStateOnDisk(bs *state.CachingBeaconState) error {
	anchorRoot, err := bs.BlockRoot()
	if err != nil {
		return err
	}
	return f.forkGraph.DumpBeaconStateOnDisk(anchorRoot, bs, false)
}

func (f *ForkChoiceStore) addPendingConsolidations(blockRoot common.Hash, pendingConsolidations *solid.ListSSZ[*solid.PendingConsolidation]) {
	addPendingList(f.forkGraph, f.pendingConsolidations, blockRoot, pendingConsolidations)
}

func (f *ForkChoiceStore) addPendingDeposits(blockRoot common.Hash, pendingDeposits *solid.ListSSZ[*solid.PendingDeposit]) {
	addPendingList(f.forkGraph, f.pendingDeposits, blockRoot, pendingDeposits)
}

func (f *ForkChoiceStore) addPendingPartialWithdrawals(blockRoot common.Hash, pendingPartialWithdrawals *solid.ListSSZ[*solid.PendingPartialWithdrawal]) {
	addPendingList(f.forkGraph, f.partialWithdrawals, blockRoot, pendingPartialWithdrawals)
}

// addPendingList stores the list of blockRoot, sharing the parent's list when both have equal elements.
func addPendingList[E comparable, T interface {
	*E
	solid.EncodableHashableSSZ
}](forkGraph fork_graph.ForkGraph, lists *lru.Cache[common.Hash, *solid.ListSSZ[T]], blockRoot common.Hash, list *solid.ListSSZ[T]) {
	if header, ok := forkGraph.GetHeader(blockRoot); ok {
		if parent, ok := lists.Get(header.ParentRoot); ok && equalElements(list, parent) {
			lists.Add(blockRoot, parent)
			return
		}
	}
	lists.Add(blockRoot, list.ShallowCopy())
}

func equalElements[E comparable, T interface {
	*E
	solid.EncodableHashableSSZ
}](a, b *solid.ListSSZ[T]) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i := range a.Len() {
		// Unchanged elements are usually the same pointer; a state rebuilt from disk holds equal copies.
		if x, y := a.Get(i), b.Get(i); x != y && *x != *y {
			return false
		}
	}
	return true
}

func (f *ForkChoiceStore) GetPendingConsolidations(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingConsolidation], bool) {
	return f.pendingConsolidations.Get(blockRoot)
}

func (f *ForkChoiceStore) GetPendingDeposits(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingDeposit], bool) {
	return f.pendingDeposits.Get(blockRoot)
}

func (f *ForkChoiceStore) GetPendingPartialWithdrawals(blockRoot common.Hash) (*solid.ListSSZ[*solid.PendingPartialWithdrawal], bool) {
	return f.partialWithdrawals.Get(blockRoot)
}

func (f *ForkChoiceStore) GetProposerLookahead(blockRoot common.Hash) (solid.Uint64VectorSSZ, bool) {
	return f.proposerLookahead.Get(blockRoot)
}

func (f *ForkChoiceStore) addPendingELPayload(block *cltypes.SignedBeaconBlock, envelope *cltypes.SignedExecutionPayloadEnvelope) {
	f.pendingELPayloadsMu.Lock()
	defer f.pendingELPayloadsMu.Unlock()
	root, ok := pendingELPayloadRoot(PendingELPayload{Block: block, Envelope: envelope})
	if ok {
		if f.IsEnvelopeRejected(root) {
			return
		}
		for _, p := range f.pendingELPayloads {
			if existingRoot, existingOk := pendingELPayloadRoot(p); existingOk && existingRoot == root {
				return
			}
		}
	}
	if len(f.pendingELPayloads) >= maxPendingELPayloads {
		log.Warn("addPendingELPayload: dropping oldest pending EL payload", "queueLen", len(f.pendingELPayloads))
		copy(f.pendingELPayloads, f.pendingELPayloads[1:])
		f.pendingELPayloads[len(f.pendingELPayloads)-1] = PendingELPayload{}
		f.pendingELPayloads = f.pendingELPayloads[:len(f.pendingELPayloads)-1]
	}
	f.pendingELPayloads = append(f.pendingELPayloads, PendingELPayload{
		Block:    block,
		Envelope: envelope,
	})
}

func pendingELPayloadRoot(p PendingELPayload) (common.Hash, bool) {
	if p.Envelope != nil && p.Envelope.Message != nil && p.Envelope.Message.BeaconBlockRoot != (common.Hash{}) {
		return p.Envelope.Message.BeaconBlockRoot, true
	}
	return common.Hash{}, false
}

// RequeuePendingELPayload schedules another EL validation attempt while the beacon block is retained.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) RequeuePendingELPayload(p PendingELPayload) {
	root, ok := pendingELPayloadRoot(p)
	if !ok {
		return
	}
	f.withRetainedBlock(root, func() { f.addPendingELPayload(p.Block, p.Envelope) })
}

// DrainPendingELPayloads returns and clears all queued EL payloads.
func (f *ForkChoiceStore) DrainPendingELPayloads() []PendingELPayload {
	return f.DrainPendingELPayloadsLimit(maxPendingELPayloads)
}

func (f *ForkChoiceStore) DrainPendingELPayloadsLimit(limit int) []PendingELPayload {
	if limit <= 0 {
		return nil
	}
	f.pendingELPayloadsMu.Lock()
	defer f.pendingELPayloadsMu.Unlock()
	if len(f.pendingELPayloads) == 0 {
		return nil
	}
	if len(f.pendingELPayloads) > limit {
		result := make([]PendingELPayload, limit)
		copy(result, f.pendingELPayloads[:limit])
		copy(f.pendingELPayloads, f.pendingELPayloads[limit:])
		clear(f.pendingELPayloads[len(f.pendingELPayloads)-limit:])
		f.pendingELPayloads = f.pendingELPayloads[:len(f.pendingELPayloads)-limit]
		return result
	}
	if cap(f.pendingELPayloads) > pendingELPayloadsShrinkCap {
		result := f.pendingELPayloads
		f.pendingELPayloads = nil
		return result
	}
	result := make([]PendingELPayload, len(f.pendingELPayloads))
	copy(result, f.pendingELPayloads)
	clear(f.pendingELPayloads)
	f.pendingELPayloads = f.pendingELPayloads[:0]
	return result
}
