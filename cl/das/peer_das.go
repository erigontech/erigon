package das

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	gossipmgr "github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/p2p/enode"
)

// The worker tick is a quarter of the shortest custody grace, within these bounds.
const (
	deferredColumnSyncMinTick = 100 * time.Millisecond
	deferredColumnSyncMaxTick = time.Second
)

// BlockGetter is an interface for getting blocks, the current slot and finalized payload decisions.
// Used to avoid import cycle with forkchoice package.
// [New in Gloas:EIP7732]
type BlockGetter interface {
	GetBlock(blockRoot common.Hash) (*cltypes.SignedBeaconBlock, bool)
	Slot() uint64
	IsFinalizedPayloadEmpty(root common.Hash, slot uint64) bool
}

// gloasBlockData holds only the fields needed from a block for GLOAS sidecar verification.
// This is much smaller than caching the full SignedBeaconBlock (~1KB vs ~100KB-2MB).
// [New in Gloas:EIP7732]
type gloasBlockData struct {
	BlobKzgCommitments      *solid.ListSSZ[*cltypes.KZGCommitment]
	SignedBeaconBlockHeader *cltypes.SignedBeaconBlockHeader
}

//go:generate mockgen -typed=true -destination=mock_services/peer_das_mock.go -package=mock_services . PeerDas
type PeerDas interface {
	Start(ctx context.Context)
	// [Modified in Gloas:EIP7732] Changed from []*SignedBlindedBeaconBlock to []ColumnSyncableSignedBlock
	// to support both pre-GLOAS (blinded) and GLOAS (non-blinded) blocks
	DownloadColumnsAndRecoverBlobs(ctx context.Context, blocks []cltypes.ColumnSyncableSignedBlock) error
	DownloadOnlyCustodyColumns(ctx context.Context, blocks []cltypes.ColumnSyncableSignedBlock) error
	// BackfillCustodyColumns fetches, in the background, the custody columns that the stored blocks
	// between fromSlot and toSlot miss.
	BackfillCustodyColumns(fromSlot, toSlot uint64)
	IsDataAvailable(slot uint64, blockRoot common.Hash) (bool, error)
	ImportColumnsFromBlobs(ctx context.Context, block *cltypes.SignedBeaconBlock, blobs [][]byte, cellProofs [][][]byte, claim func([]*cltypes.DataColumnSidecar)) ([]*cltypes.DataColumnSidecar, error)
	ImportFuluColumnsFromBlobs(ctx context.Context, column *cltypes.DataColumnSidecar, blobs [][]byte, cellProofs [][][]byte) ([]*cltypes.DataColumnSidecar, error)
	PruneBelow(ctx context.Context, slot uint64) error
	UpdateValidatorsCustody(cgc uint64)
	TryScheduleRecover(slot uint64, blockRoot common.Hash) error
	IsBlobAlreadyRecovered(blockRoot common.Hash) bool
	// BlobsFromColumns rebuilds from the stored columns the blobs of a Fulu or later block at the given indices, which are
	// ascending and unique, and with withSidecars also their Fulu blob sidecars. Nil indices select every blob of the
	// block. An index at or above the block's blob count is skipped. The returned blobs and sidecars can be shared with other
	// callers, so they must not be modified.
	BlobsFromColumns(ctx context.Context, slot uint64, blockRoot common.Hash, indices []uint64, withSidecars bool) ([]*cltypes.Blob, []*cltypes.BlobSidecar, error)
	IsColumnOverHalf(slot uint64, blockRoot common.Hash) bool
	IsArchivedMode() bool
	StateReader() peerdasstate.PeerDasStateReader
	SyncColumnDataLater(block *cltypes.SignedBeaconBlock) error
	SyncColumnDataBeforeEnvelope(block *cltypes.SignedBeaconBlock, blockRoot common.Hash)
	SetForkChoice(forkChoice BlockGetter) // [New in Gloas:EIP7732]
	// SetColumnPublisher sets how recovered columns are published. It must be called before Start.
	SetColumnPublisher(publish func(ctx context.Context, sidecars []*cltypes.DataColumnSidecar))
}

var numOfBlobRecoveryWorkers = 8

const (
	blobRecoveryValidationRetryInterval = 500 * time.Millisecond
	maxUnreadableColumnRetries          = 4
	unreadableColumnRetryCap            = blobRecoveryValidationRetryInterval << (maxUnreadableColumnRetries - 1)
	maxBlobRecoveryResultBytes          = 16 << 20

	// A recovery scheduled by a stored column starts once the quiet period has passed since the first call that found
	// the block over half, so gossip can deliver the remaining columns first; later columns do not extend the wait. A
	// block that can hold for the by-root sync (see blobRecoveryHold) restarts the wait with each column instead, so
	// gossip that keeps delivering completes the matrix before the hold starts. A deadline caps the wait: a quarter of
	// the slot before Gloas. From Gloas the columns come with the envelope, which may arrive as late as the payload
	// deadline, so the cap is the payload deadline plus the custody grace.
	blobRecoveryQuietPeriod         = 150 * time.Millisecond
	blobRecoveryDeadlineSlotDivisor = 4

	// FK20 on fewer blobs is faster than a by-root round.
	blobRecoveryHoldMinBlobs = 9
	// About the p90 of a by-root round.
	blobRecoveryHold = time.Second
)

type peerdas struct {
	state             *peerdasstate.PeerDasState
	nodeID            enode.ID
	rpc               *rpc.BeaconRpcP2P
	beaconConfig      *clparams.BeaconChainConfig
	caplinConfig      *clparams.CaplinConfig
	columnStorage     blob_storage.DataColumnStorage
	blobStorage       blob_storage.BlobStorage
	sentinel          sentinelproto.SentinelClient
	ethClock          eth_clock.EthereumClock
	gossipManager     gossipmgr.Gossip
	recoverBlobsQueue chan recoverBlobsRequest

	reconstructions *reconstructionAdmission
	blobBuildsMu    sync.Mutex
	blobBuilds      map[common.Hash]*blobBuild

	// The most recently built blocks, about 2.7 MiB each at 21 blobs. Readers share the sidecars and must not change them.
	builtBlobSidecars *lru.Cache[common.Hash, []*cltypes.BlobSidecar]

	recoveringMutex     sync.Mutex
	isRecovering        map[common.Hash]bool
	recoveryRequests    map[common.Hash]recoverBlobsRequest
	recoveryGenerations map[common.Hash]uint64
	unreadableRetries   map[common.Hash]int
	unreadableFailures  map[common.Hash]map[int64]int
	recoveryResults     map[common.Hash]*blobRecoveryResult
	recoveryResultOrder []common.Hash
	recoveryResultBytes int
	recoveryRetryOnce   sync.Once
	recoveryRetryMutex  sync.Mutex
	recoveryRetries     map[common.Hash]*delayedRecoverBlobsRequest
	recoveryRetryQueue  blobRecoveryRetryHeap
	recoveryRetryAfter  time.Time
	recoveryRetryWake   chan struct{}
	recoveryPreferRetry bool
	recoverySlots       map[uint64]*blobRecoverySlot
	recoverySlotQueue   blobRecoverySlotHeap
	recoveryPruneFloor  uint64
	blocksToCheckSync   deferredColumnSyncs
	backfills           chan struct{}
	backfillMu          sync.Mutex
	backfillPending     *slotRange

	// [New in Gloas:EIP7732] For fetching blocks to get kzg_commitments
	forkChoice     BlockGetter
	blockReader    freezeblocks.BeaconSnapshotReader
	indiciesDB     kv.RwDB
	gloasDataCache *lru.Cache[common.Hash, *gloasBlockData] // cache for GLOAS block data (~1KB per entry)
	startOnce      sync.Once
	publishColumns func(ctx context.Context, sidecars []*cltypes.DataColumnSidecar)
}

func NewPeerDas(
	rpc *rpc.BeaconRpcP2P,
	beaconConfig *clparams.BeaconChainConfig,
	caplinConfig *clparams.CaplinConfig,
	columnStorage blob_storage.DataColumnStorage,
	blobStorage blob_storage.BlobStorage,
	sentinel sentinelproto.SentinelClient,
	nodeID enode.ID,
	ethClock eth_clock.EthereumClock,
	peerDasState *peerdasstate.PeerDasState,
	gossipManager gossipmgr.Gossip,
	blockReader freezeblocks.BeaconSnapshotReader, // [New in Gloas:EIP7732]
	indiciesDB kv.RwDB, // [New in Gloas:EIP7732]
) PeerDas {
	kzg.InitKZGCtx()
	gloasDataCache, _ := lru.New[common.Hash, *gloasBlockData]("gloasDataCache", 128)
	p := &peerdas{
		state:             peerDasState,
		nodeID:            nodeID,
		rpc:               rpc,
		beaconConfig:      beaconConfig,
		caplinConfig:      caplinConfig,
		columnStorage:     columnStorage,
		blobStorage:       blobStorage,
		sentinel:          sentinel,
		ethClock:          ethClock,
		gossipManager:     gossipManager,
		recoverBlobsQueue: make(chan recoverBlobsRequest, 128),
		backfills:         make(chan struct{}, 1),

		recoveringMutex:     sync.Mutex{},
		isRecovering:        make(map[common.Hash]bool),
		recoveryRequests:    make(map[common.Hash]recoverBlobsRequest),
		recoveryGenerations: make(map[common.Hash]uint64),
		recoveryResults:     make(map[common.Hash]*blobRecoveryResult),
		recoveryRetries:     make(map[common.Hash]*delayedRecoverBlobsRequest),
		recoveryRetryWake:   make(chan struct{}, numOfBlobRecoveryWorkers),

		blocksToCheckSync: deferredColumnSyncs{wake: make(chan struct{}, 1)},

		blockReader:    blockReader,
		indiciesDB:     indiciesDB,
		gloasDataCache: gloasDataCache,
	}
	p.initBlobBuilds()
	return p
}

func (d *peerdas) Start(ctx context.Context) {
	d.startOnce.Do(func() {
		var storedCgc, raiseSlot uint64
		if err := d.indiciesDB.View(ctx, func(tx kv.Tx) error {
			var err error
			if storedCgc, err = beacon_indicies.ReadHighestCustodyGroupCount(tx); err != nil {
				return err
			}
			raiseSlot, err = beacon_indicies.ReadCustodyRaiseSlot(tx)
			return err
		}); err != nil {
			log.Warn("[peerdas] failed to read highest custody group count and custody raise slot", "err", err)
		} else {
			d.state.RaiseAdvertisedCgc(storedCgc)
			if raiseSlot == 0 && storedCgc > d.beaconConfig.SamplesPerSlot {
				raiseSlot = d.nextSlot()
				d.state.SetCustodyRaiseSlot(raiseSlot)
				if err := d.indiciesDB.Update(ctx, func(tx kv.RwTx) error {
					return beacon_indicies.WriteCustodyRaiseSlot(tx, raiseSlot)
				}); err != nil {
					log.Warn("[peerdas] failed to write custody raise slot", "err", err)
				}
			} else {
				d.state.SetCustodyRaiseSlot(raiseSlot)
			}
		}
		if d.blobRecoveryEnabled() {
			peerdasutils.WarmUpRecovery()
		}
		d.resubscribeGossip()
		for range numOfBlobRecoveryWorkers {
			go d.blobsRecoverWorker(ctx)
		}
		go d.syncColumnDataWorker(ctx)
		go d.custodyBackfillWorker(ctx)
	})
}

func (d *peerdas) StateReader() peerdasstate.PeerDasStateReader {
	return d.state
}

// SetForkChoice sets the fork choice storage reader.
// This is called after forkChoice is initialized to avoid circular dependency.
// [New in Gloas:EIP7732]
func (d *peerdas) SetForkChoice(forkChoice BlockGetter) {
	d.forkChoice = forkChoice
}

func (d *peerdas) SetColumnPublisher(publish func(ctx context.Context, sidecars []*cltypes.DataColumnSidecar)) {
	d.publishColumns = publish
}

// getGloasData retrieves the GLOAS block data (kzg_commitments and SignedBlockHeader) for sidecar verification.
// Uses LRU cache (~1KB per entry), tries forkChoice first (recent blocks), then falls back to blockReader (historical blocks).
// [New in Gloas:EIP7732]
func (d *peerdas) getGloasData(ctx context.Context, blockRoot common.Hash) (*gloasBlockData, error) {
	// Check cache first
	if data, ok := d.gloasDataCache.Get(blockRoot); ok {
		return data, nil
	}

	// Try forkChoice first (in-memory recent blocks)
	if d.forkChoice != nil {
		if block, ok := d.forkChoice.GetBlock(blockRoot); ok {
			data := d.extractGloasData(block)
			if data != nil {
				d.gloasDataCache.Add(blockRoot, data)
			}
			return data, nil
		}
	}

	// Fall back to blockReader for historical blocks
	if d.blockReader != nil && d.indiciesDB != nil {
		tx, err := d.indiciesDB.BeginRo(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()

		block, err := d.blockReader.ReadBlockByRoot(ctx, tx, blockRoot)
		if err != nil {
			return nil, err
		}
		if block != nil {
			data := d.extractGloasData(block)
			if data != nil {
				d.gloasDataCache.Add(blockRoot, data)
			}
			return data, nil
		}
	}

	return nil, errors.New("block not found for GLOAS")
}

// extractGloasData extracts the needed fields from a SignedBeaconBlock for GLOAS.
// [New in Gloas:EIP7732]
func (d *peerdas) extractGloasData(block *cltypes.SignedBeaconBlock) *gloasBlockData {
	if block == nil {
		return nil
	}
	bid := block.Block.Body.SignedExecutionPayloadBid
	if bid == nil || bid.Message == nil {
		return nil
	}
	return &gloasBlockData{
		BlobKzgCommitments:      &bid.Message.BlobKzgCommitments,
		SignedBeaconBlockHeader: block.SignedBeaconBlockHeader(),
	}
}

// getKzgCommitmentsForGloas retrieves kzg_commitments for GLOAS sidecar verification.
// For GLOAS, kzg_commitments come from block.body.signed_execution_payload_bid.message.blob_kzg_commitments.
// [New in Gloas:EIP7732]
func (d *peerdas) getKzgCommitmentsForGloas(ctx context.Context, blockRoot common.Hash) (*solid.ListSSZ[*cltypes.KZGCommitment], error) {
	data, err := d.getGloasData(ctx, blockRoot)
	if err != nil {
		return nil, err
	}
	if data == nil || data.BlobKzgCommitments == nil {
		return nil, errors.New("kzg_commitments not found in block for GLOAS")
	}
	return data.BlobKzgCommitments, nil
}

// getSignedBlockHeaderForGloas retrieves SignedBlockHeader for GLOAS blob recovery.
// For GLOAS, SignedBlockHeader is not in the sidecar, so we get it from the block.
// [New in Gloas:EIP7732]
func (d *peerdas) getSignedBlockHeaderForGloas(ctx context.Context, blockRoot common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	data, err := d.getGloasData(ctx, blockRoot)
	if err != nil {
		return nil, err
	}
	if data == nil || data.SignedBeaconBlockHeader == nil {
		return nil, errors.New("SignedBlockHeader not found in block for GLOAS")
	}
	return data.SignedBeaconBlockHeader, nil
}

func (d *peerdas) IsBlobAlreadyRecovered(blockRoot common.Hash) bool {
	recovered, err := d.hasRecoveredBlobs(blockRoot)
	if err != nil {
		log.Warn("failed to get kzg commitments count", "err", err, "blockRoot", blockRoot)
	}
	return recovered
}

func (d *peerdas) hasRecoveredBlobs(blockRoot common.Hash) (bool, error) {
	count, err := d.blobStorage.KzgCommitmentsCount(context.Background(), blockRoot)
	return err == nil && count > 0, err
}

// lazyBlobSidecars reports whether the blobs of the slot are built from the stored columns on request instead of being
// stored by recovery. A block whose columns are pruned is also outside the blob window.
func (d *peerdas) lazyBlobSidecars(slot uint64) bool {
	cfg := d.beaconConfig
	return d.keepsAllColumns(slot) &&
		!d.IsArchivedMode() &&
		d.caplinConfig.ColumnKeepSlots == 0 &&
		!d.caplinConfig.BlobPruningDisabled &&
		cfg.MinEpochsForDataColumnSidecarsRequests >= cfg.MinEpochsForBlobSidecarsRequests &&
		cfg.MinEpochsForBlockRequests() >= cfg.MinEpochsForBlobSidecarsRequests
}

func (d *peerdas) keepsAllColumns(slot uint64) bool {
	cfg := d.beaconConfig
	return cfg.GetCurrentStateVersion(slot/cfg.SlotsPerEpoch) >= clparams.FuluVersion && d.state.IsSupernode() && slot >= d.state.GetCustodyRaiseSlot()
}

func (d *peerdas) recoveryDone(ctx context.Context, slot uint64, blockRoot common.Hash) (bool, error) {
	if d.lazyBlobSidecars(slot) {
		columns, err := d.columnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
		return len(columns) == int(d.beaconConfig.NumberOfColumns), err
	}
	count, err := d.blobStorage.KzgCommitmentsCount(ctx, blockRoot)
	if err != nil || count == 0 || !d.keepsAllColumns(slot) {
		return count > 0, err
	}
	// The count row does not prove that the files exist, and this node can rebuild a missing one.
	return blob_storage.BlobsStored(ctx, d.blobStorage, slot, blockRoot, int(count))
}

type blobRecoveryMetadata struct {
	slot        uint64
	blockRoot   common.Hash
	version     clparams.StateVersion
	signature   common.Bytes96
	commitments []common.Bytes48
}

func newBlobRecoveryMetadata(block cltypes.ColumnSyncableSignedBlock, blockRoot common.Hash) (*blobRecoveryMetadata, error) {
	commitments := block.GetBlobKzgCommitments()
	if commitments == nil {
		return nil, errors.New("missing blob commitments")
	}
	metadata := &blobRecoveryMetadata{
		slot:        block.GetSlot(),
		blockRoot:   blockRoot,
		version:     block.Version(),
		commitments: make([]common.Bytes48, commitments.Len()),
	}
	// Read through the interface: a concrete type switch here let a wrapper that overrides the root
	// skip the signature, which turned the mismatch rejections below into no-ops.
	metadata.signature = block.BlockSignature()
	for i := range commitments.Len() {
		commitment := commitments.Get(i)
		if commitment == nil {
			return nil, errors.New("nil blob commitment")
		}
		metadata.commitments[i] = common.Bytes48(*commitment)
	}
	return metadata, nil
}

type blobRecoveryValidation uint8

const (
	blobRecoveryUnavailable blobRecoveryValidation = iota
	blobRecoveryInvalid
	blobRecoveryComplete
)

func (d *peerdas) validateStoredBlobRecoveryMetadata(ctx context.Context, metadata *blobRecoveryMetadata, count uint32) blobRecoveryValidation {
	if metadata == nil || len(metadata.commitments) == 0 || int(count) != len(metadata.commitments) {
		if metadata != nil && len(metadata.commitments) == 0 {
			return blobRecoveryComplete
		}
		return blobRecoveryInvalid
	}
	sidecars, found, err := d.blobStorage.ReadBlobSidecars(ctx, metadata.slot, metadata.blockRoot)
	if err != nil {
		return blobRecoveryUnavailable
	}
	if !found || len(sidecars) != len(metadata.commitments) {
		return blobRecoveryInvalid
	}
	seen := make([]bool, len(metadata.commitments))
	for _, sidecar := range sidecars {
		if sidecar == nil || sidecar.SignedBlockHeader == nil || sidecar.SignedBlockHeader.Header == nil || sidecar.Index >= uint64(len(metadata.commitments)) || seen[sidecar.Index] {
			return blobRecoveryInvalid
		}
		root, err := sidecar.SignedBlockHeader.Header.HashSSZ()
		if err != nil || root != metadata.blockRoot || sidecar.SignedBlockHeader.Header.Slot != metadata.slot || sidecar.SignedBlockHeader.Signature != metadata.signature || sidecar.KzgCommitment != metadata.commitments[sidecar.Index] {
			return blobRecoveryInvalid
		}
		seen[sidecar.Index] = true
	}
	if blob_storage.VerifyBlobSidecars(sidecars, metadata.version, nil) != nil {
		return blobRecoveryInvalid
	}
	return blobRecoveryComplete
}

func (d *peerdas) storedBlobRecoveryValidation(ctx context.Context, metadata *blobRecoveryMetadata) (blobRecoveryValidation, uint32) {
	if metadata == nil {
		return blobRecoveryInvalid, 0
	}
	count, err := d.blobStorage.KzgCommitmentsCount(ctx, metadata.blockRoot)
	if err != nil {
		log.Warn("failed to get kzg commitments count", "err", err, "blockRoot", metadata.blockRoot)
		return blobRecoveryUnavailable, 0
	}
	return d.validateStoredBlobRecoveryMetadata(ctx, metadata, count), count
}

func (d *peerdas) IsColumnOverHalf(slot uint64, blockRoot common.Hash) bool {
	available, err := d.hasEnoughColumns(slot, blockRoot)
	if err != nil {
		log.Warn("failed to get saved column index", "err", err, "blockRoot", blockRoot)
		return false
	}
	return available
}

func (d *peerdas) hasEnoughColumns(slot uint64, blockRoot common.Hash) (bool, error) {
	columns, err := d.columnStorage.GetSavedColumnIndex(context.Background(), slot, blockRoot)
	if err != nil {
		return false, err
	}
	return len(columns) >= int(d.beaconConfig.NumberOfColumns+1)/2, nil
}

func (d *peerdas) IsArchivedMode() bool {
	return d.caplinConfig.IsArchivedMode()
}

// blobRecoveryEnabled reports whether this node recovers blobs from columns, which needs Fulu on the chain.
func (d *peerdas) blobRecoveryEnabled() bool {
	return d.beaconConfig.FuluForkEpoch != math.MaxUint64 && (d.IsArchivedMode() || d.state.IsSupernode())
}

func (d *peerdas) IsDataAvailable(slot uint64, blockRoot common.Hash) (bool, error) {
	if d.IsArchivedMode() {
		available, columnErr := d.hasEnoughColumns(slot, blockRoot)
		if available {
			return true, nil
		}
		// Recovered blobs prove availability even if the column index is unreadable.
		recovered, blobErr := d.hasRecoveredBlobs(blockRoot)
		if recovered {
			return true, nil
		}
		return false, errors.Join(columnErr, blobErr)
	}
	return d.isMyColumnDataAvailable(slot, blockRoot)
}

// ColumnsToStore reports which data columns of a block this node keeps: its custody columns, or all of them in archive
// mode or when the custody set is unknown.
func ColumnsToStore(d PeerDas) func(columnIndex uint64) bool {
	all := func(uint64) bool { return true }
	if d == nil || d.IsArchivedMode() {
		return all
	}
	custody, err := d.StateReader().GetMyCustodyColumns()
	if err != nil || len(custody) == 0 {
		return all
	}
	return func(columnIndex uint64) bool { return custody[columnIndex] }
}

func (d *peerdas) isMyColumnDataAvailable(slot uint64, blockRoot common.Hash) (bool, error) {
	expectedCustodies, err := d.state.GetMyCustodyColumns()
	if err != nil {
		return false, err
	}
	if len(expectedCustodies) == 0 {
		// this case is not reasonable due to empty node ID
		existingColumns, err := d.columnStorage.GetSavedColumnIndex(context.Background(), slot, blockRoot)
		if err != nil {
			return false, err
		}
		return len(existingColumns) == int(d.beaconConfig.NumberOfColumns), nil
	}
	for column := range expectedCustodies {
		exists, err := d.columnStorage.ColumnSidecarExists(context.Background(), slot, blockRoot, int64(column))
		if err != nil || !exists {
			return false, err
		}
	}
	return true, nil
}

func (d *peerdas) resubscribeGossip() {
	if d.IsArchivedMode() {
		// subscribe to all subnets
		for subnet := range d.beaconConfig.DataColumnSidecarSubnetCount {
			topicName := gossip.TopicNameDataColumnSidecar(subnet)
			expiry := time.Unix(0, math.MaxInt64)
			if err := d.gossipManager.SubscribeWithExpiry(topicName, expiry); err != nil {
				log.Warn("[peerdas] failed to subscribe to column sidecar subnet", "err", err, "subnet", subnet)
			} else {
				log.Debug("[peerdas] subscribed to column sidecar subnet", "subnet", subnet)
			}
		}
		return
	}

	// subscribe to the columns in our custody group
	custodyColumns, err := d.state.GetMyCustodyColumns()
	if err != nil {
		log.Warn("failed to get my custody columns", "err", err)
		return
	}
	for column := range custodyColumns {
		subnet := ComputeSubnetForDataColumnSidecar(column)
		topicName := gossip.TopicNameDataColumnSidecar(subnet)
		expiry := time.Unix(0, math.MaxInt64)
		if err := d.gossipManager.SubscribeWithExpiry(topicName, expiry); err != nil {
			log.Warn("[peerdas] failed to subscribe to column sidecar", "err", err, "column", column, "subnet", subnet)
		} else {
			log.Debug("[peerdas] subscribed to column sidecar", "column", column, "subnet", subnet)
		}
	}
}

// nextSlot is the custody raise slot of a raise made now: a block up to the current slot may
// already be checked with the old custody columns. Fork choice admits blocks up to its own slot,
// which does not follow the wall clock back.
func (d *peerdas) nextSlot() uint64 {
	slot := d.ethClock.GetCurrentSlot()
	if d.forkChoice != nil {
		slot = max(slot, d.forkChoice.Slot())
	}
	return slot + 1
}

func (d *peerdas) UpdateValidatorsCustody(cgc uint64) {
	adCgcChanged := d.state.SetCustodyGroupCount(cgc, d.nextSlot)
	if adCgcChanged {
		if err := d.indiciesDB.Update(context.Background(), func(tx kv.RwTx) error {
			if err := beacon_indicies.WriteHighestCustodyGroupCount(tx, cgc); err != nil {
				return err
			}
			return beacon_indicies.WriteCustodyRaiseSlot(tx, d.state.GetCustodyRaiseSlot())
		}); err != nil {
			log.Warn("[peerdas] failed to write highest custody group count and custody raise slot", "err", err)
		}
		if !d.IsArchivedMode() {
			// subscribe more topics, advertised cgc is increased
			d.resubscribeGossip()
		}
	}
}

// InitEarliestAvailableSlot advertises the stored columns before the first prune, which runs
// only once the node reaches the head; until then the zero value would claim the full history.
func InitEarliestAvailableSlot(ctx context.Context, state *peerdasstate.PeerDasState, columnStorage blob_storage.DataColumnStorage, beaconConfig *clparams.BeaconChainConfig, caplinConfig *clparams.CaplinConfig, currentSlot uint64) {
	stored, found, err := columnStorage.EarliestStoredSlot(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Warn("[peerdas] failed to read the earliest stored column slot", "err", err)
	}
	if err != nil || !found {
		state.SetEarliestAvailableSlot(currentSlot + 1)
		return
	}
	state.SetEarliestAvailableSlot(max(caplinConfig.ColumnRetentionFloor(beaconConfig, currentSlot), stored))
}

func (d *peerdas) PruneBelow(ctx context.Context, slot uint64) error {
	err := d.columnStorage.PruneBelow(ctx, slot)
	if errors.Is(err, blob_storage.ErrPruneNotStarted) {
		return err
	}
	d.pruneBlobRecoveriesBelow(slot)
	// The prune floor does not mean the columns above it are stored, so advertise the earliest
	// stored column slot when it is higher. It drops when a backfill stores earlier columns.
	stored, found, storedErr := d.columnStorage.EarliestStoredSlot(ctx)
	if storedErr == nil {
		d.state.SetLocalReadFloor(max(slot, stored))
		if !found {
			// Nothing to serve: never move down to the floor.
			stored = d.state.GetEarliestAvailableSlot()
		}
		d.state.SetEarliestAvailableSlot(max(slot, stored))
		return err
	}
	if errors.Is(storedErr, context.Canceled) { // shutdown
		return storedErr
	}
	log.Warn("[peerdas] failed to read the earliest stored column slot", "err", storedErr)
	if slot == 0 || slot > d.state.GetLocalReadFloor() {
		d.state.SetLocalReadFloor(slot)
	}
	if slot == 0 || slot > d.state.GetEarliestAvailableSlot() {
		d.state.SetEarliestAvailableSlot(slot)
	}
	return err
}

func (d *peerdas) pruneBlobRecoveriesBelow(slot uint64) {
	d.initBlobRecoveryRetries()
	d.recoveryRetryMutex.Lock()
	d.recoveringMutex.Lock()
	d.initBlobRecoveryOwnershipLocked()
	if slot > d.recoveryPruneFloor {
		d.recoveryPruneFloor = slot
	}
	for d.recoverySlotQueue.Len() > 0 && d.recoverySlotQueue[0].slot < d.recoveryPruneFloor {
		ownedSlot := heap.Pop(&d.recoverySlotQueue).(*blobRecoverySlot)
		delete(d.recoverySlots, ownedSlot.slot)
		for root := range ownedSlot.roots {
			d.removeBlobRecoveryResultLocked(root)
			if d.isRecovering[root] {
				continue
			}
			d.removeDelayedBlobRecoveryLocked(root)
			delete(d.isRecovering, root)
			delete(d.recoveryRequests, root)
			delete(d.recoveryGenerations, root)
			delete(d.unreadableRetries, root)
			delete(d.unreadableFailures, root)
		}
	}
	d.recoveringMutex.Unlock()
	d.recoveryRetryMutex.Unlock()
	select {
	case d.recoveryRetryWake <- struct{}{}:
	default:
	}
}

type recoverBlobsRequest struct {
	slot      uint64
	blockRoot common.Hash
	metadata  *blobRecoveryMetadata
	// waitFrom is when the quiet period starts: the first call that found the block over half, or the latest call that
	// found the root holdable. Zero starts the recovery at once.
	waitFrom time.Time
	// holdable marks a request for a root that can hold for the by-root sync; it replaces an earlier owned request
	// without metadata, which restarts the wait.
	holdable bool

	unreadableColumn bool
}

type delayedRecoverBlobsRequest struct {
	request   recoverBlobsRequest
	notBefore time.Time
	heapIndex int
}

type blobRecoveryRetryHeap []*delayedRecoverBlobsRequest

func (h blobRecoveryRetryHeap) Len() int { return len(h) }

func (h blobRecoveryRetryHeap) Less(i, j int) bool {
	return h[i].notBefore.Before(h[j].notBefore)
}

func (h blobRecoveryRetryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *blobRecoveryRetryHeap) Push(value any) {
	delayed := value.(*delayedRecoverBlobsRequest)
	delayed.heapIndex = len(*h)
	*h = append(*h, delayed)
}

func (h *blobRecoveryRetryHeap) Pop() any {
	old := *h
	last := len(old) - 1
	delayed := old[last]
	old[last] = nil
	delayed.heapIndex = -1
	*h = old[:last]
	return delayed
}

type blobRecoverySlot struct {
	slot      uint64
	roots     map[common.Hash]struct{}
	heapIndex int
}

type blobRecoverySlotHeap []*blobRecoverySlot

func (h blobRecoverySlotHeap) Len() int { return len(h) }

func (h blobRecoverySlotHeap) Less(i, j int) bool { return h[i].slot < h[j].slot }

func (h blobRecoverySlotHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *blobRecoverySlotHeap) Push(value any) {
	slot := value.(*blobRecoverySlot)
	slot.heapIndex = len(*h)
	*h = append(*h, slot)
}

func (h *blobRecoverySlotHeap) Pop() any {
	old := *h
	last := len(old) - 1
	slot := old[last]
	old[last] = nil
	slot.heapIndex = -1
	*h = old[:last]
	return slot
}

type blobRecoveryResult struct {
	existingColumns            []uint64
	isGloas                    bool
	kzgCommitmentsFromBlock    *solid.ListSSZ[*cltypes.KZGCommitment]
	signedBlockHeaderFromBlock *cltypes.SignedBeaconBlockHeader
	anyColumnSidecar           *cltypes.DataColumnSidecar
	blobMatrix                 [][]cltypes.MatrixEntry
	blobSidecars               []*cltypes.BlobSidecar
	numberOfBlobs              uint64
	timeRecoverMatrix          time.Duration
	timeRecoverBlobs           time.Duration
	encodedBytes               int
	columnsStored              bool
}

func newBlobRecoveryResult(
	existingColumns []uint64,
	isGloas bool,
	kzgCommitmentsFromBlock *solid.ListSSZ[*cltypes.KZGCommitment],
	signedBlockHeaderFromBlock *cltypes.SignedBeaconBlockHeader,
	anyColumnSidecar *cltypes.DataColumnSidecar,
	blobMatrix [][]cltypes.MatrixEntry,
	numberOfBlobs uint64,
	timeRecoverMatrix time.Duration,
) *blobRecoveryResult {
	encodedBytes := len(existingColumns) * 8
	if anyColumnSidecar != nil {
		encodedBytes += anyColumnSidecar.EncodingSizeSSZ()
	}
	if kzgCommitmentsFromBlock != nil {
		encodedBytes += kzgCommitmentsFromBlock.EncodingSizeSSZ()
	}
	for _, entries := range blobMatrix {
		for i := range entries {
			encodedBytes += entries[i].EncodingSizeSSZ()
		}
	}
	// The blob sidecars are built later; they are counted now so encodedBytes never changes once the result is cached.
	encodedBytes += len(blobMatrix) * (&cltypes.BlobSidecar{}).EncodingSizeSSZ()
	return &blobRecoveryResult{
		existingColumns:            existingColumns,
		isGloas:                    isGloas,
		kzgCommitmentsFromBlock:    kzgCommitmentsFromBlock,
		signedBlockHeaderFromBlock: signedBlockHeaderFromBlock,
		anyColumnSidecar:           anyColumnSidecar,
		blobMatrix:                 blobMatrix,
		numberOfBlobs:              numberOfBlobs,
		timeRecoverMatrix:          timeRecoverMatrix,
		encodedBytes:               encodedBytes,
	}
}

func (d *peerdas) initBlobRecoveryRetries() {
	d.recoveryRetryOnce.Do(func() {
		if d.recoveryRetries == nil {
			d.recoveryRetries = make(map[common.Hash]*delayedRecoverBlobsRequest)
		}
		if d.recoveryRetryWake == nil {
			d.recoveryRetryWake = make(chan struct{}, numOfBlobRecoveryWorkers)
		}
	})
}

func (d *peerdas) initBlobRecoveryOwnershipLocked() {
	if d.isRecovering == nil {
		d.isRecovering = make(map[common.Hash]bool)
	}
	if d.recoveryRequests == nil {
		d.recoveryRequests = make(map[common.Hash]recoverBlobsRequest)
	}
	if d.recoveryGenerations == nil {
		d.recoveryGenerations = make(map[common.Hash]uint64)
	}
	if d.recoveryResults == nil {
		d.recoveryResults = make(map[common.Hash]*blobRecoveryResult)
	}
	if d.unreadableRetries == nil {
		d.unreadableRetries = make(map[common.Hash]int)
	}
	if d.unreadableFailures == nil {
		d.unreadableFailures = make(map[common.Hash]map[int64]int)
	}
	if d.recoverySlots == nil {
		d.recoverySlots = make(map[uint64]*blobRecoverySlot)
	}
}

func blobRecoveryRetryServiceInterval() time.Duration {
	workers := max(numOfBlobRecoveryWorkers, 1)
	return blobRecoveryValidationRetryInterval / time.Duration(workers)
}

func (d *peerdas) trackBlobRecoverySlotLocked(request recoverBlobsRequest) {
	slot := d.recoverySlots[request.slot]
	if slot == nil {
		slot = &blobRecoverySlot{slot: request.slot, roots: make(map[common.Hash]struct{})}
		d.recoverySlots[request.slot] = slot
		heap.Push(&d.recoverySlotQueue, slot)
	}
	slot.roots[request.blockRoot] = struct{}{}
}

func (d *peerdas) removeBlobRecoverySlotLocked(request recoverBlobsRequest) {
	slot := d.recoverySlots[request.slot]
	if slot == nil {
		return
	}
	delete(slot.roots, request.blockRoot)
	if len(slot.roots) == 0 {
		heap.Remove(&d.recoverySlotQueue, slot.heapIndex)
		delete(d.recoverySlots, request.slot)
	}
}

func (d *peerdas) removeBlobRecoveryOwnershipLocked(blockRoot common.Hash) {
	request, exists := d.recoveryRequests[blockRoot]
	delete(d.isRecovering, blockRoot)
	delete(d.recoveryRequests, blockRoot)
	delete(d.recoveryGenerations, blockRoot)
	delete(d.unreadableRetries, blockRoot)
	delete(d.unreadableFailures, blockRoot)
	d.removeBlobRecoveryResultLocked(blockRoot)
	if exists {
		d.removeBlobRecoverySlotLocked(request)
	}
}

func (d *peerdas) removeDelayedBlobRecoveryLocked(blockRoot common.Hash) {
	delayed := d.recoveryRetries[blockRoot]
	if delayed == nil {
		return
	}
	heap.Remove(&d.recoveryRetryQueue, delayed.heapIndex)
	delete(d.recoveryRetries, blockRoot)
}

func (d *peerdas) blobRecoveryResult(blockRoot common.Hash) *blobRecoveryResult {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	return d.recoveryResults[blockRoot]
}

func (d *peerdas) authoritativeBlobRecoveryRequest(request recoverBlobsRequest) recoverBlobsRequest {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	if owned, exists := d.recoveryRequests[request.blockRoot]; exists {
		return owned
	}
	return request
}

func (d *peerdas) cacheBlobRecoveryResult(blockRoot common.Hash, result *blobRecoveryResult) bool {
	if result == nil || result.encodedBytes > maxBlobRecoveryResultBytes {
		return false
	}
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	d.initBlobRecoveryOwnershipLocked()
	if request, exists := d.recoveryRequests[blockRoot]; exists && request.slot < d.recoveryPruneFloor {
		return false
	}
	d.removeBlobRecoveryResultLocked(blockRoot)
	for d.recoveryResultBytes+result.encodedBytes > maxBlobRecoveryResultBytes && len(d.recoveryResultOrder) > 0 {
		evictedRoot := d.recoveryResultOrder[0]
		d.removeBlobRecoveryResultLocked(evictedRoot)
	}
	d.recoveryResultOrder = append(d.recoveryResultOrder, blockRoot)
	d.recoveryResults[blockRoot] = result
	d.recoveryResultBytes += result.encodedBytes
	return true
}

func (d *peerdas) removeBlobRecoveryResultLocked(blockRoot common.Hash) {
	result := d.recoveryResults[blockRoot]
	if result == nil {
		return
	}
	d.recoveryResultBytes -= result.encodedBytes
	delete(d.recoveryResults, blockRoot)
	for i, root := range d.recoveryResultOrder {
		if root == blockRoot {
			copy(d.recoveryResultOrder[i:], d.recoveryResultOrder[i+1:])
			d.recoveryResultOrder = d.recoveryResultOrder[:len(d.recoveryResultOrder)-1]
			break
		}
	}
}

func (d *peerdas) removeBlobRecoveryResult(blockRoot common.Hash) {
	d.recoveringMutex.Lock()
	d.removeBlobRecoveryResultLocked(blockRoot)
	d.recoveringMutex.Unlock()
}

func (d *peerdas) delayBlobRecovery(request recoverBlobsRequest) bool {
	return d.delayBlobRecoveryBy(request, blobRecoveryValidationRetryInterval)
}

func (d *peerdas) retryUnreadableBlobRecovery(request recoverBlobsRequest, unreadableColumns []int64) (retryScheduled bool, persistentColumns []int64) {
	d.recoveringMutex.Lock()
	d.initBlobRecoveryOwnershipLocked()
	retries := d.unreadableRetries[request.blockRoot]
	failures := d.unreadableFailures[request.blockRoot]
	if failures == nil {
		failures = make(map[int64]int)
		d.unreadableFailures[request.blockRoot] = failures
	}
	for _, column := range unreadableColumns {
		failures[column]++
	}
	d.unreadableRetries[request.blockRoot] = retries + 1
	if retries >= maxUnreadableColumnRetries {
		persistentColumns = unreadableColumns
		for _, failed := range failures {
			if failed <= retries {
				persistentColumns = nil
			}
		}
		d.recoveringMutex.Unlock()
		return false, persistentColumns
	}
	d.recoveringMutex.Unlock()
	return d.delayBlobRecoveryBy(request, blobRecoveryValidationRetryInterval<<retries), nil
}

func (d *peerdas) firstUnreadableAttempt(blockRoot common.Hash) bool {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	d.initBlobRecoveryOwnershipLocked()
	if _, seen := d.unreadableFailures[blockRoot]; seen {
		return false
	}
	d.unreadableFailures[blockRoot] = make(map[int64]int)
	return true
}

func (d *peerdas) markUnreadableColumn(blockRoot common.Hash) {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	d.initBlobRecoveryOwnershipLocked()
	d.markUnreadableColumnLocked(blockRoot)
}

func (d *peerdas) markUnreadableColumnLocked(blockRoot common.Hash) {
	d.unreadableRetries[blockRoot] += 0
}

func (d *peerdas) hasUnreadableColumn(blockRoot common.Hash) bool {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	_, marked := d.unreadableRetries[blockRoot]
	return marked
}

func (d *peerdas) removeUnreadableColumns(ctx context.Context, slot uint64, blockRoot common.Hash, columns []int64) {
	if len(columns) == 0 {
		return
	}
	log.Warn("[blobsRecover] removing unreadable column sidecars", "slot", slot, "blockRoot", blockRoot, "columnIndices", columns)
	if err := d.columnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, columns...); err != nil {
		log.Warn("[blobsRecover] failed to remove column sidecars", "slot", slot, "blockRoot", blockRoot, "columnIndices", columns, "err", err)
	}
}

func (d *peerdas) removeColumnsOneByOne(ctx context.Context, slot uint64, blockRoot common.Hash, columns []int64) {
	if len(columns) == 0 {
		return
	}
	log.Warn("[blobsRecover] removing unreadable column sidecars", "slot", slot, "blockRoot", blockRoot, "columnIndices", columns)
	var failed []int64
	var removeErr error
	for _, column := range columns {
		if err := d.columnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, column); err != nil {
			failed, removeErr = append(failed, column), err
		}
	}
	if len(failed) > 0 {
		log.Warn("[blobsRecover] failed to remove column sidecars", "slot", slot, "blockRoot", blockRoot, "columnIndices", failed, "err", removeErr)
	}
}

func (d *peerdas) delayBlobRecoveryBy(request recoverBlobsRequest, delay time.Duration) bool {
	d.initBlobRecoveryRetries()
	d.recoveryRetryMutex.Lock()
	d.recoveringMutex.Lock()
	d.initBlobRecoveryOwnershipLocked()
	if owned, exists := d.recoveryRequests[request.blockRoot]; exists {
		request = owned
	} else {
		d.recoveryRequests[request.blockRoot] = request
		d.recoveryGenerations[request.blockRoot] = 1
		d.trackBlobRecoverySlotLocked(request)
	}
	if request.slot < d.recoveryPruneFloor {
		d.removeDelayedBlobRecoveryLocked(request.blockRoot)
		d.removeBlobRecoveryOwnershipLocked(request.blockRoot)
		d.recoveringMutex.Unlock()
		d.recoveryRetryMutex.Unlock()
		return false
	}
	d.isRecovering[request.blockRoot] = false
	d.recoveringMutex.Unlock()

	notBefore := time.Now().Add(delay)
	if existing := d.recoveryRetries[request.blockRoot]; existing != nil {
		existing.request = request
		existing.notBefore = notBefore
		heap.Fix(&d.recoveryRetryQueue, existing.heapIndex)
	} else {
		delayed := &delayedRecoverBlobsRequest{request: request, notBefore: notBefore, heapIndex: -1}
		d.recoveryRetries[request.blockRoot] = delayed
		heap.Push(&d.recoveryRetryQueue, delayed)
	}
	d.recoveryRetryMutex.Unlock()
	select {
	case d.recoveryRetryWake <- struct{}{}:
	default:
	}
	return true
}

// parkBlobRecovery releases the claim until the owned request's quiet period has passed, and reports whether it parked.
func (d *peerdas) parkBlobRecovery(blockRoot common.Hash, deadline time.Time) bool {
	return d.parkBlobRecoveryUntil(blockRoot, deadline, time.Time{})
}

// parkBlobRecoveryUntil is parkBlobRecovery that also keeps the root parked until holdUntil.
func (d *peerdas) parkBlobRecoveryUntil(blockRoot common.Hash, deadline, holdUntil time.Time) bool {
	d.recoveringMutex.Lock()
	notBefore := blobRecoveryNotBefore(d.recoveryRequests[blockRoot], deadline)
	if holdUntil.After(notBefore) {
		notBefore = holdUntil
	}
	if !time.Now().Before(notBefore) {
		d.recoveringMutex.Unlock()
		return false
	}
	d.isRecovering[blockRoot] = false
	d.recoveringMutex.Unlock()
	time.AfterFunc(time.Until(notBefore), func() { d.requeueParkedBlobRecovery(blockRoot) })
	return true
}

func (d *peerdas) requeueParkedBlobRecovery(blockRoot common.Hash) {
	d.recoveringMutex.Lock()
	request, exists := d.recoveryRequests[blockRoot]
	if !exists {
		d.recoveringMutex.Unlock()
		return
	}
	select {
	case d.recoverBlobsQueue <- request:
		d.recoveringMutex.Unlock()
	default:
		d.recoveringMutex.Unlock()
		d.delayBlobRecovery(request)
	}
}

func (d *peerdas) nextBlobRecoveryRequest(ctx context.Context) (recoverBlobsRequest, bool) {
	d.initBlobRecoveryRetries()
	for {
		now := time.Now()
		var next time.Time
		d.recoveryRetryMutex.Lock()
		if d.recoveryRetryQueue.Len() > 0 {
			next = d.recoveryRetryQueue[0].notBefore
			if d.recoveryRetryAfter.After(next) {
				next = d.recoveryRetryAfter
			}
		}
		if !next.IsZero() && !next.After(now) {
			if !d.recoveryPreferRetry {
				select {
				case request := <-d.recoverBlobsQueue:
					d.recoveryPreferRetry = true
					d.recoveryRetryMutex.Unlock()
					return request, true
				default:
				}
			}
			delayed := heap.Pop(&d.recoveryRetryQueue).(*delayedRecoverBlobsRequest)
			delete(d.recoveryRetries, delayed.request.blockRoot)
			d.recoveryRetryAfter = now.Add(blobRecoveryRetryServiceInterval())
			d.recoveryPreferRetry = false
			d.recoveryRetryMutex.Unlock()
			return delayed.request, true
		}
		d.recoveryRetryMutex.Unlock()

		if next.IsZero() {
			select {
			case <-ctx.Done():
				return recoverBlobsRequest{}, false
			case request := <-d.recoverBlobsQueue:
				return request, true
			case <-d.recoveryRetryWake:
			}
			continue
		}

		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return recoverBlobsRequest{}, false
		case request := <-d.recoverBlobsQueue:
			timer.Stop()
			return request, true
		case <-d.recoveryRetryWake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (d *peerdas) claimBlobRecovery(request recoverBlobsRequest) (recoverBlobsRequest, uint64, bool) {
	d.recoveringMutex.Lock()
	defer d.recoveringMutex.Unlock()
	d.initBlobRecoveryOwnershipLocked()
	if request.slot < d.recoveryPruneFloor {
		d.removeBlobRecoveryOwnershipLocked(request.blockRoot)
		return recoverBlobsRequest{}, 0, false
	}
	active, exists := d.isRecovering[request.blockRoot]
	if active {
		return recoverBlobsRequest{}, 0, false
	}
	if !exists {
		d.isRecovering[request.blockRoot] = false
		d.recoveryRequests[request.blockRoot] = request
		d.recoveryGenerations[request.blockRoot] = 1
		d.trackBlobRecoverySlotLocked(request)
	}
	owned, exists := d.recoveryRequests[request.blockRoot]
	if !exists {
		owned = request
		d.recoveryRequests[request.blockRoot] = request
		d.recoveryGenerations[request.blockRoot] = 1
		d.trackBlobRecoverySlotLocked(request)
	}
	d.isRecovering[request.blockRoot] = true
	return owned, d.recoveryGenerations[request.blockRoot], true
}

func (d *peerdas) releaseBlobRecovery(blockRoot common.Hash, generation uint64) {
	d.recoveringMutex.Lock()
	request, exists := d.recoveryRequests[blockRoot]
	if !exists {
		d.recoveringMutex.Unlock()
		return
	}
	if request.slot < d.recoveryPruneFloor {
		d.removeBlobRecoveryOwnershipLocked(blockRoot)
		d.recoveringMutex.Unlock()
		return
	}
	if current := d.recoveryGenerations[blockRoot]; current != generation {
		d.isRecovering[blockRoot] = false
		d.recoveringMutex.Unlock()
		d.delayBlobRecovery(request)
		return
	}
	d.removeBlobRecoveryOwnershipLocked(blockRoot)
	d.recoveringMutex.Unlock()
}

func (d *peerdas) clearDelayedBlobRecoveries() {
	d.initBlobRecoveryRetries()
	d.recoveryRetryMutex.Lock()
	d.recoveringMutex.Lock()
	d.recoveryRetries = make(map[common.Hash]*delayedRecoverBlobsRequest)
	d.recoveryRetryQueue = nil
	d.recoveryRetryAfter = time.Time{}
	d.recoveryPreferRetry = false
	for root, active := range d.isRecovering {
		if !active {
			d.removeBlobRecoveryOwnershipLocked(root)
		}
	}
	d.recoveryResults = make(map[common.Hash]*blobRecoveryResult)
	d.recoveryResultOrder = nil
	d.recoveryResultBytes = 0
	d.recoveringMutex.Unlock()
	d.recoveryRetryMutex.Unlock()
}

func (d *peerdas) enqueueBlobRecovery(request recoverBlobsRequest) error {
	d.recoveringMutex.Lock()
	d.initBlobRecoveryOwnershipLocked()
	if request.slot < d.recoveryPruneFloor {
		d.recoveringMutex.Unlock()
		return nil
	}
	if request.unreadableColumn {
		d.markUnreadableColumnLocked(request.blockRoot)
	}
	if _, ok := d.isRecovering[request.blockRoot]; ok {
		owned, exists := d.recoveryRequests[request.blockRoot]
		if owned.metadata == nil && request.metadata != nil {
			d.recoveryRequests[request.blockRoot] = request
			d.recoveryGenerations[request.blockRoot]++
		} else if exists && owned.metadata == nil && request.holdable && request.waitFrom.After(owned.waitFrom) {
			d.recoveryRequests[request.blockRoot] = request
		}
		d.recoveringMutex.Unlock()
		return nil
	}
	d.isRecovering[request.blockRoot] = false
	d.recoveryRequests[request.blockRoot] = request
	d.recoveryGenerations[request.blockRoot] = 1
	d.trackBlobRecoverySlotLocked(request)
	select {
	case d.recoverBlobsQueue <- request:
		d.recoveringMutex.Unlock()
		return nil
	default:
		d.recoveringMutex.Unlock()
		d.delayBlobRecovery(request)
		return nil
	}
}

// storeRecoveredColumns reports whether the custody columns were known and every reconstructed custody column was
// written, and how many reconstructed columns failed verification. A column that failed is neither stored nor
// published. A repeated call rebuilds only the columns still missing from storage.
func (d *peerdas) storeRecoveredColumns(ctx context.Context, slot uint64, blockRoot common.Hash, result *blobRecoveryResult) (timeAddColumns time.Duration, completed bool, invalidColumns int) {
	isGloas := result.isGloas
	anyColumnSidecar := result.anyColumnSidecar
	// Columns stored while the matrix was recovered need no rebuild.
	existingColumns := d.withStoredColumns(ctx, slot, blockRoot, result.existingColumns)

	custodyColumns, err := d.state.GetMyCustodyColumns()
	if err != nil {
		log.Warn("[blobsRecover] failed to get my custody columns", "err", err, "slot", slot, "blockRoot", blockRoot)
		return 0, false, 0
	}
	// Reconstructed columns are published on the subnets this node subscribes to, and stored if in custody. Recovery
	// runs only on an archive node or a supernode, and a supernode has every column in custody.
	subscribedToAll := d.publishColumns != nil && d.IsArchivedMode()
	var rebuilt []*cltypes.DataColumnSidecar
	beginAddColumns := time.Now()
	for columnIndex := range d.beaconConfig.NumberOfColumns {
		_, inCustody := custodyColumns[columnIndex]
		if !inCustody && !subscribedToAll || slices.Contains(existingColumns, columnIndex) {
			continue
		}
		blobSize := anyColumnSidecar.Column.Len()
		version := d.beaconConfig.GetCurrentStateVersion(slot / d.beaconConfig.SlotsPerEpoch)
		sidecar := cltypes.NewDataColumnSidecarWithVersion(version)
		sidecar.Index = columnIndex
		// [Modified in Gloas:EIP7732] GLOAS sidecars don't have KzgCommitmentsInclusionProof and KzgCommitments
		if isGloas {
			sidecar.Slot = slot
			sidecar.BeaconBlockRoot = blockRoot
		} else {
			sidecar.SignedBlockHeader = anyColumnSidecar.SignedBlockHeader
			sidecar.KzgCommitmentsInclusionProof = anyColumnSidecar.KzgCommitmentsInclusionProof
			sidecar.KzgCommitments = anyColumnSidecar.KzgCommitments
		}
		for i := range blobSize {
			// cell
			sidecar.Column.Append(&result.blobMatrix[i][columnIndex].Cell)
			// kzg proof
			sidecar.KzgProofs.Append(&result.blobMatrix[i][columnIndex].KzgProof)
		}
		// verify the sidecar
		// [Modified in Gloas:EIP7732] Version-aware verification
		if isGloas {
			if !VerifyDataColumnSidecarWithCommitments(sidecar, result.kzgCommitmentsFromBlock) {
				log.Warn("[blobsRecover] failed to verify column sidecar (GLOAS)", "slot", slot, "blockRoot", blockRoot, "column", columnIndex)
				invalidColumns++
				continue
			}
		} else {
			if !VerifyDataColumnSidecar(sidecar) {
				log.Warn("[blobsRecover] failed to verify column sidecar", "slot", slot, "blockRoot", blockRoot, "column", columnIndex)
				invalidColumns++
				continue
			}
			if !VerifyDataColumnSidecarInclusionProof(sidecar) {
				log.Warn("[blobsRecover] failed to verify column sidecar inclusion proof", "slot", slot, "blockRoot", blockRoot, "column", columnIndex)
				invalidColumns++
				continue
			}
		}
		rebuilt = append(rebuilt, sidecar)
	}
	kzgCommitments := result.kzgCommitmentsFromBlock
	if !isGloas {
		kzgCommitments = anyColumnSidecar.KzgCommitments
	}
	rebuilt, invalid := splitByKZGProofs(rebuilt, kzgCommitments)
	invalidColumns += len(invalid)
	for _, sidecar := range invalid {
		log.Warn("[blobsRecover] failed to verify column sidecar kzg proofs", "slot", slot, "blockRoot", blockRoot, "column", sidecar.Index)
	}
	var toStore []*cltypes.DataColumnSidecar
	for _, sidecar := range rebuilt {
		if _, inCustody := custodyColumns[sidecar.Index]; inCustody {
			toStore = append(toStore, sidecar)
		}
	}
	failed, err := d.writeColumnSidecarsBatched(ctx, slot, blockRoot, toStore)
	if err != nil {
		log.Warn("[blobsRecover] failed to write column sidecars", "slot", slot, "blockRoot", blockRoot, "failedColumns", slices.Sorted(maps.Keys(failed)), "err", err)
	}
	// A published column is marked seen, so a column that failed to write is left for a gossip copy to store.
	toPublish := slices.DeleteFunc(rebuilt, func(s *cltypes.DataColumnSidecar) bool { return failed[s.Index] })
	if d.publishColumns != nil && len(toPublish) > 0 {
		d.publishInBackground(ctx, toPublish)
	}
	return time.Since(beginAddColumns), err == nil, invalidColumns
}

// withStoredColumns returns known together with the columns stored for the block now, or known if the read fails. The
// union keeps the earlier indices when a prune has dropped the block's columns meanwhile.
func (d *peerdas) withStoredColumns(ctx context.Context, slot uint64, blockRoot common.Hash, known []uint64) []uint64 {
	stored, err := d.columnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
	if err != nil {
		log.Warn("[blobsRecover] failed to get saved column index after recovering the matrix", "err", err, "slot", slot, "blockRoot", blockRoot)
		return known
	}
	columns := slices.Concat(known, stored)
	slices.Sort(columns)
	return slices.Compact(columns)
}

// removeNonCustodyColumns removes the stored columns outside the custody group. They are the recovery inputs on a node
// that is not a supernode, so this runs only once the blob sidecars are stored.
func (d *peerdas) removeNonCustodyColumns(ctx context.Context, slot uint64, blockRoot common.Hash, existingColumns []uint64) time.Duration {
	existingColumns = d.withStoredColumns(ctx, slot, blockRoot, existingColumns)
	custodyColumns, err := d.state.GetMyCustodyColumns()
	if err != nil {
		log.Warn("[blobsRecover] failed to get my custody columns", "err", err, "slot", slot, "blockRoot", blockRoot)
		return 0
	}
	begin := time.Now()
	toRemove := []int64{}
	for _, column := range existingColumns {
		if _, ok := custodyColumns[column]; !ok {
			toRemove = append(toRemove, int64(column))
		}
	}
	if err := d.columnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, toRemove...); err != nil {
		log.Warn("[blobsRecover] failed to remove column sidecars", "err", err, "slot", slot, "blockRoot", blockRoot, "columns", toRemove)
	}
	return time.Since(begin)
}

func (d *peerdas) buildBlobSidecars(slot uint64, blockRoot common.Hash, result *blobRecoveryResult) bool {
	// Recover blobs from the matrix
	beginRecoverBlobs := time.Now()
	commitments, header, inclusionProof := result.kzgCommitmentsFromBlock, result.signedBlockHeaderFromBlock, solid.HashVectorSSZ(nil)
	if !result.isGloas {
		commitments, header, inclusionProof = result.anyColumnSidecar.KzgCommitments, result.anyColumnSidecar.SignedBlockHeader, result.anyColumnSidecar.KzgCommitmentsInclusionProof
	}
	blobSidecars := make([]*cltypes.BlobSidecar, 0, len(result.blobMatrix))
	for blobIndex, blobEntries := range result.blobMatrix {
		var blob cltypes.Blob
		// blob
		if len(blobEntries) != int(d.beaconConfig.NumberOfColumns) {
			log.Warn("[blobsRecover] invalid blob entries", "blobIndex", blobIndex, "slot", slot, "blockRoot", blockRoot, "blobEntries", len(blobEntries))
			return false
		}
		for i := range len(blobEntries) / 2 {
			if copied := copy(blob[i*cltypes.BytesPerCell:], blobEntries[i].Cell[:]); copied != cltypes.BytesPerCell {
				log.Warn("[blobsRecover] failed to copy cell", "blobIndex", blobIndex, "slot", slot, "blockRoot", blockRoot)
				return false
			}
		}
		blobSidecar, err := newBlobSidecar(blobIndex, &blob, commitments, header, inclusionProof, 0 /* numGoRoutines */)
		if err != nil {
			log.Warn("[blobsRecover] failed to compute blob kzg proof", "blobIndex", blobIndex, "slot", slot, "blockRoot", blockRoot)
			return false
		}
		blobSidecars = append(blobSidecars, blobSidecar)
	}
	result.blobSidecars = blobSidecars
	result.timeRecoverBlobs = time.Since(beginRecoverBlobs)
	return true
}

// newBlobSidecar builds the sidecar of the blob at index. A nil columnInclusionProof leaves the inclusion proof empty.
func newBlobSidecar(index int, blob *cltypes.Blob, commitments *solid.ListSSZ[*cltypes.KZGCommitment], header *cltypes.SignedBeaconBlockHeader, columnInclusionProof solid.HashVectorSSZ, numGoRoutines int) (*cltypes.BlobSidecar, error) {
	kzgCommitment := common.Bytes48(*commitments.Get(index))
	ckzgBlob := goethkzg.Blob(*blob)
	proof, err := kzg.Ctx().ComputeBlobKZGProof(&ckzgBlob, goethkzg.KZGCommitment(kzgCommitment), numGoRoutines)
	if err != nil {
		return nil, err
	}
	inclusionProof := solid.NewHashVector(cltypes.CommitmentBranchSize)
	if columnInclusionProof != nil {
		branchProof := commitments.ElementProof(index)
		for i := range branchProof {
			inclusionProof.Set(i, branchProof[i])
		}
		for i := range columnInclusionProof.Length() {
			inclusionProof.Set(i+len(branchProof), columnInclusionProof.Get(i))
		}
	}
	return cltypes.NewBlobSidecar(uint64(index), blob, kzgCommitment, common.Bytes48(proof), header, inclusionProof), nil
}

func VerifyDataColumnSidecarForBlock(sidecar *cltypes.DataColumnSidecar, blockRoot common.Hash) bool {
	if sidecar.SignedBlockHeader == nil || sidecar.SignedBlockHeader.Header == nil {
		return false
	}
	root, err := sidecar.SignedBlockHeader.Header.HashSSZ()
	return err == nil && root == blockRoot && VerifyDataColumnSidecar(sidecar) && VerifyDataColumnSidecarInclusionProof(sidecar)
}

func isBlockColumn(sidecar *cltypes.DataColumnSidecar, blockRoot common.Hash, isGloas bool, gloasCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
	if isGloas {
		return sidecar.BeaconBlockRoot == blockRoot && VerifyDataColumnSidecarWithCommitments(sidecar, gloasCommitments)
	}
	return VerifyDataColumnSidecarForBlock(sidecar, blockRoot)
}

func (d *peerdas) blobsRecoverWorker(ctx context.Context) {
	defer d.clearDelayedBlobRecoveries()
	recover := func(toRecover recoverBlobsRequest) (retryScheduled bool) {
		if ctx.Err() != nil {
			return
		}
		begin := time.Now()
		log.Debug("[blobsRecover] recovering blobs", "slot", toRecover.slot, "blockRoot", toRecover.blockRoot)
		slot, blockRoot := toRecover.slot, toRecover.blockRoot
		result := d.blobRecoveryResult(blockRoot)
		if result == nil {
			result = func() (result *blobRecoveryResult) {
				existingColumns, err := d.columnStorage.GetSavedColumnIndex(ctx, slot, blockRoot)
				if err != nil {
					log.Warn("[blobsRecover] failed to get saved column index", "err", err)
					if ctx.Err() == nil {
						retryScheduled = d.delayBlobRecovery(toRecover)
					}
					return
				}
				if ctx.Err() != nil {
					return
				}
				if len(existingColumns) < int(d.beaconConfig.NumberOfColumns+1)/2 && !d.hasUnreadableColumn(blockRoot) {
					log.Debug("[blobsRecover] not enough columns to recover", "slot", slot, "blockRoot", blockRoot, "existingColumns", len(existingColumns))
					return
				}
				if d.holdBlobRecovery(toRecover, len(existingColumns)) {
					retryScheduled = true
					return
				}

				// [Modified in Gloas:EIP7732] For GLOAS, kzg_commitments and SignedBlockHeader come from block
				epoch := slot / d.beaconConfig.SlotsPerEpoch
				isGloas := d.beaconConfig.GetCurrentStateVersion(epoch) >= clparams.GloasVersion
				var kzgCommitmentsFromBlock *solid.ListSSZ[*cltypes.KZGCommitment]
				var signedBlockHeaderFromBlock *cltypes.SignedBeaconBlockHeader
				if isGloas {
					kzgCommitmentsFromBlock, err = d.getKzgCommitmentsForGloas(ctx, blockRoot)
					if err != nil {
						log.Warn("[blobsRecover] failed to get kzg commitments for GLOAS", "err", err, "slot", slot, "blockRoot", blockRoot)
						return
					}
					signedBlockHeaderFromBlock, err = d.getSignedBlockHeaderForGloas(ctx, blockRoot)
					if err != nil {
						log.Warn("[blobsRecover] failed to get signed block header for GLOAS", "err", err, "slot", slot, "blockRoot", blockRoot)
						return
					}
				}

				// Recover the matrix from the column sidecars
				matrixEntries := []cltypes.MatrixEntry{}
				var anyColumnSidecar *cltypes.DataColumnSidecar
				acceptedColumns := make([]uint64, 0, len(existingColumns))
				var unreadableColumns, unremovedColumns []int64
				var unreadableErr error
				warnUnreadable := func() {
					if len(unreadableColumns) > 0 {
						logUnreadable := log.Debug
						if d.firstUnreadableAttempt(blockRoot) {
							logUnreadable = log.Warn
						}
						logUnreadable("[blobsRecover] failed to read column sidecars", "slot", slot, "blockRoot", blockRoot,
							"unreadableColumns", len(unreadableColumns), "err", unreadableErr)
					}
				}
				for _, columnIndex := range existingColumns {
					if ctx.Err() != nil {
						return
					}
					sidecar, err := d.columnStorage.ReadColumnSidecarByColumnIndex(ctx, slot, blockRoot, int64(columnIndex))
					if err != nil {
						log.Debug("[blobsRecover] failed to read column sidecar", "err", err)
						if ctx.Err() != nil {
							return
						}
						if !errors.Is(err, os.ErrNotExist) {
							delay := blobRecoveryValidationRetryInterval
							if len(unreadableColumns) > 0 {
								delay = unreadableColumnRetryCap
							}
							warnUnreadable()
							retryScheduled = d.delayBlobRecoveryBy(toRecover, delay)
							return
						}
						if errors.Is(err, blob_storage.ErrColumnUnreadable) {
							unreadableColumns = append(unreadableColumns, int64(columnIndex))
							unreadableErr = err
							d.markUnreadableColumn(blockRoot)
							continue
						}
						if removeErr := d.columnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, int64(columnIndex)); removeErr != nil {
							log.Debug("[blobsRecover] failed to remove column sidecar", "err", removeErr)
							unremovedColumns = append(unremovedColumns, int64(columnIndex))
						}
						continue
					}
					if !isBlockColumn(sidecar, blockRoot, isGloas, kzgCommitmentsFromBlock) {
						log.Warn("[blobsRecover] removing malformed column sidecar", "slot", slot, "blockRoot", blockRoot, "columnIndex", columnIndex,
							"cells", sidecar.Column.Len(), "kzgProofs", sidecar.KzgProofs.Len())
						if removeErr := d.columnStorage.RemoveColumnSidecars(ctx, slot, blockRoot, int64(columnIndex)); removeErr != nil {
							log.Debug("[blobsRecover] failed to remove column sidecar", "err", removeErr)
							unremovedColumns = append(unremovedColumns, int64(columnIndex))
						}
						continue
					}
					for i := 0; i < sidecar.Column.Len(); i++ {
						matrixEntries = append(matrixEntries, cltypes.MatrixEntry{
							Cell:        *sidecar.Column.Get(i),
							KzgProof:    *sidecar.KzgProofs.Get(i),
							RowIndex:    uint64(i),
							ColumnIndex: columnIndex,
						})
					}
					if anyColumnSidecar == nil {
						anyColumnSidecar = sidecar
					}
					acceptedColumns = append(acceptedColumns, columnIndex)
				}
				warnUnreadable()
				if len(acceptedColumns) < int(d.beaconConfig.NumberOfColumns+1)/2 {
					log.Debug("[blobsRecover] not enough well-formed columns to recover", "slot", slot, "blockRoot", blockRoot, "acceptedColumns", len(acceptedColumns), "existingColumns", len(existingColumns))
					if len(unreadableColumns) > 0 && ctx.Err() == nil {
						if len(acceptedColumns) == 0 {
							retryScheduled = d.delayBlobRecoveryBy(toRecover, unreadableColumnRetryCap)
						} else {
							var persistentColumns []int64
							retryScheduled, persistentColumns = d.retryUnreadableBlobRecovery(toRecover, unreadableColumns)
							if !retryScheduled {
								d.removeColumnsOneByOne(ctx, slot, blockRoot, append(persistentColumns, unremovedColumns...))
							}
						}
					}
					return
				}
				// recover matrix
				beginRecoverMatrix := time.Now()
				numberOfBlobs := uint64(anyColumnSidecar.Column.Len())
				if ctx.Err() != nil {
					return
				}
				blobMatrix, err := peerdasutils.RecoverMatrix(matrixEntries, numberOfBlobs)
				if err != nil {
					log.Warn("[blobsRecover] failed to recover matrix", "err", err, "slot", slot, "blockRoot", blockRoot, "numberOfBlobs", numberOfBlobs)
					return
				}
				timeRecoverMatrix := time.Since(beginRecoverMatrix)
				if ctx.Err() != nil {
					return
				}
				d.removeUnreadableColumns(ctx, slot, blockRoot, append(unreadableColumns, unremovedColumns...))
				log.Trace("[blobsRecover] recovered matrix", "slot", slot, "blockRoot", blockRoot, "numberOfBlobs", numberOfBlobs)

				return newBlobRecoveryResult(acceptedColumns, isGloas, kzgCommitmentsFromBlock, signedBlockHeaderFromBlock, anyColumnSidecar, blobMatrix, numberOfBlobs, timeRecoverMatrix)
			}()
			if result == nil {
				return
			}
		}
		toRecover = d.authoritativeBlobRecoveryRequest(toRecover)
		if toRecover.metadata != nil {
			validation, _ := d.storedBlobRecoveryValidation(ctx, toRecover.metadata)
			if validation == blobRecoveryUnavailable && ctx.Err() == nil {
				d.cacheBlobRecoveryResult(blockRoot, result)
				return d.delayBlobRecovery(toRecover)
			}
			if validation != blobRecoveryInvalid {
				return
			}
		} else {
			done, err := d.recoveryDone(ctx, slot, blockRoot)
			if err != nil && ctx.Err() == nil {
				d.cacheBlobRecoveryResult(blockRoot, result)
				return d.delayBlobRecovery(toRecover)
			}
			if err != nil || done {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		var timeAddColumns time.Duration
		if !result.columnsStored {
			var invalidColumns int
			timeAddColumns, result.columnsStored, invalidColumns = d.storeRecoveredColumns(ctx, slot, blockRoot, result)
			if invalidColumns > 0 {
				d.removeBlobRecoveryResult(blockRoot)
				return
			}
		}
		if d.lazyBlobSidecars(slot) {
			d.removeBlobRecoveryResult(blockRoot)
			return false
		}
		if result.blobSidecars == nil && !d.buildBlobSidecars(slot, blockRoot, result) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		if err := d.blobStorage.WriteBlobSidecars(ctx, blockRoot, result.blobSidecars); err != nil {
			log.Warn("[blobsRecover] failed to write blob sidecars", "err", err, "slot", slot, "blockRoot", blockRoot)
			if ctx.Err() == nil {
				d.cacheBlobRecoveryResult(blockRoot, result)
				return d.delayBlobRecovery(toRecover)
			}
			return
		}
		d.removeBlobRecoveryResult(blockRoot)
		log.Trace("[blobsRecover] saved blobs", "slot", slot, "blockRoot", blockRoot, "numberOfBlobs", result.numberOfBlobs)
		timeRemoveColumns := d.removeNonCustodyColumns(ctx, slot, blockRoot, result.existingColumns)
		log.Debug("[blobsRecover] recovering done", "slot", slot, "blockRoot", blockRoot, "numberOfBlobs", result.numberOfBlobs, "elapsedTime", time.Since(begin),
			"timeRecoverMatrix", result.timeRecoverMatrix, "timeRecoverBlobs", result.timeRecoverBlobs, "timeRemoveColumns", timeRemoveColumns, "timeAddColumns", timeAddColumns)
		return false
	}

	// main loop
	for {
		toRecover, ok := d.nextBlobRecoveryRequest(ctx)
		if !ok {
			return
		}
		var generation uint64
		toRecover, generation, ok = d.claimBlobRecovery(toRecover)
		if !ok {
			continue
		}

		var retryScheduled bool
		switch {
		case !toRecover.waitFrom.IsZero() &&
			d.parkBlobRecovery(toRecover.blockRoot, d.blobRecoveryDeadlineAt(toRecover.slot)):
			retryScheduled = true
		case ctx.Err() != nil:
		case toRecover.metadata != nil:
			validation, _ := d.storedBlobRecoveryValidation(ctx, toRecover.metadata)
			switch validation {
			case blobRecoveryUnavailable:
				if ctx.Err() == nil {
					retryScheduled = d.delayBlobRecovery(toRecover)
				}
			case blobRecoveryInvalid:
				retryScheduled = recover(toRecover)
			}
		default:
			done, err := d.recoveryDone(ctx, toRecover.slot, toRecover.blockRoot)
			if err != nil {
				if ctx.Err() == nil {
					retryScheduled = d.delayBlobRecovery(toRecover)
				}
			} else if (!done || d.lazyBlobSidecars(toRecover.slot) && d.hasUnreadableColumn(toRecover.blockRoot)) && ctx.Err() == nil {
				retryScheduled = recover(toRecover)
			}
		}
		if !retryScheduled {
			d.releaseBlobRecovery(toRecover.blockRoot, generation)
		}
	}
}

func blobRecoveryNotBefore(request recoverBlobsRequest, deadline time.Time) time.Time {
	if request.waitFrom.IsZero() {
		return time.Time{}
	}
	notBefore := request.waitFrom.Add(blobRecoveryQuietPeriod)
	if deadline.Before(notBefore) {
		return deadline
	}
	return notBefore
}

// holdBlobRecovery parks a recovery that a stored column scheduled on a supernode that is not archiving, and that misses
// columns of a block with many blobs, so the by-root column sync can fetch them before FK20 runs. It reports whether it
// parked. The queue and recovery locks are taken one after the other, never nested.
func (d *peerdas) holdBlobRecovery(request recoverBlobsRequest, storedColumns int) bool {
	if request.waitFrom.IsZero() || storedColumns >= int(d.beaconConfig.NumberOfColumns) || d.IsArchivedMode() {
		return false
	}
	now := time.Now()
	deadline := d.blobRecoveryDeadlineAt(request.slot)
	holdUntil := now.Add(min(blobRecoveryHold, deadline.Sub(now)))
	if !holdUntil.After(now) {
		return false
	}
	hold, attemptMoved, blobs := d.blocksToCheckSync.prioritiseFirstAttempt(request.blockRoot, now)
	if !hold || !d.parkBlobRecoveryUntil(request.blockRoot, deadline, holdUntil) {
		return false
	}
	log.Debug("[blobsRecover] holding the recovery for the column sync", "slot", request.slot, "blockRoot", request.blockRoot,
		"blobs", blobs, "missingColumns", int(d.beaconConfig.NumberOfColumns)-storedColumns, "attemptMoved", attemptMoved)
	return true
}

func (d *peerdas) blobRecoveryDeadlineAt(slot uint64) time.Time {
	return d.ethClock.GetSlotTime(slot).Add(d.blobRecoveryDeadline(slot))
}

func (d *peerdas) blobRecoveryDeadline(slot uint64) time.Duration {
	if d.beaconConfig.GetCurrentStateVersion(slot/d.beaconConfig.SlotsPerEpoch) < clparams.GloasVersion {
		return d.slotDuration() / blobRecoveryDeadlineSlotDivisor
	}
	return time.Duration(d.payloadDueMs())*time.Millisecond + d.custodyGrace(true)
}

func (d *peerdas) TryScheduleRecover(slot uint64, blockRoot common.Hash) error {
	return d.tryScheduleRecover(slot, blockRoot, nil)
}

func (d *peerdas) tryScheduleRecover(slot uint64, blockRoot common.Hash, metadata *blobRecoveryMetadata) error {
	return d.scheduleRecover(slot, blockRoot, metadata, true, false)
}

// scheduleRepair asks for the rebuild of a column that a blob request needs. It never restarts the quiet period of an
// owned recovery, because a failed request brings no column.
func (d *peerdas) scheduleRepair(slot uint64, blockRoot common.Hash, unreadableColumn bool) error {
	return d.scheduleRecover(slot, blockRoot, nil, false, unreadableColumn)
}

func (d *peerdas) scheduleRecover(slot uint64, blockRoot common.Hash, metadata *blobRecoveryMetadata, mayRestartWait, unreadableColumn bool) error {
	if !d.blobRecoveryEnabled() {
		return nil
	}

	if !d.IsColumnOverHalf(slot, blockRoot) {
		return nil
	}
	if metadata == nil {
		if done, err := d.recoveryDone(context.Background(), slot, blockRoot); err != nil {
			log.Warn("[peerdas] failed to check whether the blobs are recovered", "err", err, "slot", slot, "blockRoot", blockRoot)
		} else if done {
			return nil
		}
	}

	request := recoverBlobsRequest{
		slot:             slot,
		blockRoot:        blockRoot,
		metadata:         metadata,
		unreadableColumn: unreadableColumn,
	}
	if metadata == nil {
		request.waitFrom = time.Now()
		request.holdable = mayRestartWait && !d.IsArchivedMode() && d.blocksToCheckSync.holdable(blockRoot)
	}
	return d.enqueueBlobRecovery(request)
}

var allColumns = func() map[cltypes.CustodyIndex]bool {
	columns := map[cltypes.CustodyIndex]bool{}
	for i := range 128 {
		columns[cltypes.CustodyIndex(i)] = true
	}
	return columns
}()

// DownloadMissingColumns downloads the missing columns for the given blocks but not recover the blobs
func (d *peerdas) DownloadOnlyCustodyColumns(ctx context.Context, blocks []cltypes.ColumnSyncableSignedBlock) error {
	custodyColumns, err := d.state.GetMyCustodyColumns()
	if err != nil {
		return err
	}

	batchBlcokSize := 4
	wg := sync.WaitGroup{}
	for i := 0; i < len(blocks); i += batchBlcokSize {
		blocks := blocks[i:min(i+batchBlcokSize, len(blocks))]
		wg.Go(func() {
			req, err := initializeDownloadRequest(blocks, d.beaconConfig, d.columnStorage, custodyColumns)
			if err != nil {
				log.Warn("failed to initialize download request", "err", err)
				return
			}
			d.runDownload(ctx, req, false)
		})
	}
	wg.Wait()
	return nil
}

func (d *peerdas) DownloadColumnsAndRecoverBlobs(ctx context.Context, blocks []cltypes.ColumnSyncableSignedBlock) error {
	// filter out blocks that don't need to be processed
	recoveryDetails := []*blobRecoveryMetadata{}
	validatedBlobCounts := make(map[common.Hash]uint32)
	for _, block := range blocks {
		kzgCommitments := block.GetBlobKzgCommitments()
		if block.Version() < clparams.FuluVersion ||
			kzgCommitments == nil ||
			kzgCommitments.Len() == 0 {
			continue
		}
		root, err := block.BlockHashSSZ()
		if err != nil {
			log.Warn("failed to get block root", "err", err)
			continue
		}

		metadata, err := newBlobRecoveryMetadata(block, root)
		if err != nil {
			log.Warn("failed to build blob recovery metadata", "err", err, "blockRoot", root)
			continue
		}
		validation, count := d.storedBlobRecoveryValidation(ctx, metadata)
		if validation != blobRecoveryUnavailable {
			validatedBlobCounts[root] = count
		}
		complete := validation == blobRecoveryComplete
		if d.IsColumnOverHalf(block.GetSlot(), root) || complete {
			if !complete {
				if err := d.tryScheduleRecover(block.GetSlot(), root, metadata); err != nil {
					log.Debug("failed to schedule recover", "err", err)
				}
			}
			continue
		}
		recoveryDetails = append(recoveryDetails, metadata)
	}

	if len(recoveryDetails) == 0 {
		return nil
	}

	begin := time.Now()
	defer func() {
		slots := make([]uint64, 0, len(blocks))
		for _, block := range blocks {
			slots = append(slots, block.GetSlot())
		}
		log.Debug("DownloadColumnsAndRecoverBlobs", "elapsed", time.Since(begin), "slots", slots)
	}()

	// initialize the download request
	batchBlcokSize := 4
	wg := sync.WaitGroup{}
	for i := 0; i < len(recoveryDetails); i += batchBlcokSize {
		details := recoveryDetails[i:min(i+batchBlcokSize, len(recoveryDetails))]
		wg.Go(func() {
			req, err := initializeDownloadRequestFromRecoveryDetails(details, validatedBlobCounts, d.beaconConfig, d.columnStorage, allColumns)
			if err != nil {
				log.Warn("failed to initialize download request", "err", err)
				return
			}
			d.runDownload(ctx, req, true)
		})
	}
	wg.Wait()
	return nil
}

type resolvedColumn struct {
	slot      uint64
	blockRoot common.Hash
}

func (d *peerdas) runDownload(ctx context.Context, req *downloadRequest, needToRecoverBlobs bool) {
	type resultData struct {
		sidecars  []*cltypes.DataColumnSidecar
		pid       string
		reqLength int
		requested map[requestedDataColumn]struct{}
		err       error
	}
	if req.remainingEntriesCount() == 0 {
		return
	}

	stopChan := make(chan struct{})
	defer close(stopChan)
	resultChan := make(chan resultData, 64)
	go func(req *downloadRequest) {
		// send the request in a loop with a ticker to avoid overwhelming the peer
		// keep trying until the request is done
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		wg := sync.WaitGroup{}
	loop:
		for {
			select {
			case <-stopChan:
				break loop
			case <-ticker.C:
				wg.Go(func() {
					cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					ids, requested := req.requestData()
					if ids.Len() == 0 {
						return
					}
					s, pid, filtered, err := d.rpc.SendColumnSidecarsByRootIdentifierReqWithSnapshot(cctx, ids)
					requested = requestedDataColumnsForPayload(requested, filtered)
					reqLength := len(requested)
					select {
					case resultChan <- resultData{
						sidecars:  s,
						pid:       pid,
						reqLength: reqLength,
						requested: requested,
						err:       err,
					}:
					default:
						// just drop it if the channel is full
					}
				})
			}
		}
		wg.Wait()
		close(resultChan)
	}(req)

	// check if the column data is over half at the same time because we might also receive the column sidecars from other peers
	halfCheckTicker := time.NewTicker(500 * time.Millisecond)
	defer halfCheckTicker.Stop()
mainloop:
	for {
		select {
		case <-ctx.Done():
			break mainloop
		case <-halfCheckTicker.C:
			for _, entry := range req.remainingEntries() {
				if needToRecoverBlobs {
					metadata := req.recovery(entry.blockRoot)
					if d.IsColumnOverHalf(entry.slot, entry.blockRoot) {
						req.removeBlock(entry.slot, entry.blockRoot)
						if err := d.tryScheduleRecover(entry.slot, entry.blockRoot, metadata); err != nil {
							log.Debug("failed to schedule recover", "err", err)
						}
					} else if metadata != nil {
						count, err := d.blobStorage.KzgCommitmentsCount(ctx, entry.blockRoot)
						if err == nil && req.blobCountNeedsValidation(entry.blockRoot, count) {
							validation := d.validateStoredBlobRecoveryMetadata(ctx, metadata, count)
							if validation != blobRecoveryUnavailable {
								req.updateValidatedBlobCount(entry.blockRoot, count)
							}
							if validation == blobRecoveryComplete {
								req.removeBlock(entry.slot, entry.blockRoot)
							}
						}
					}
				} else {
					available, err := d.isMyColumnDataAvailable(entry.slot, entry.blockRoot)
					if err != nil {
						log.Debug("failed to check if column data is available", "err", err)
						continue
					}
					if available {
						req.removeBlock(entry.slot, entry.blockRoot)
					}
				}
			}
			if req.remainingEntriesCount() == 0 {
				break mainloop
			}
		case result := <-resultChan:
			if result.err != nil {
				if httpreqresp.IsResourceUnavailable(result.err) {
					log.Trace("column sidecars unavailable from peer", "pid", result.pid, "err", result.err)
					continue
				}
				log.Debug("failed to download columns from peer", "pid", result.pid, "err", result.err)
				//d.rpc.BanPeer(result.pid)
				continue
			}
			if len(result.sidecars) == 0 {
				continue
			}
			log.Debug("received column sidecars", "pid", result.pid, "reqLength", result.reqLength, "count", len(result.sidecars))
			if len(result.sidecars) > result.reqLength {
				log.Debug("rejecting over-cardinality column response", "pid", result.pid, "reqLength", result.reqLength, "count", len(result.sidecars))
				d.rpc.BanPeerForInvalidData(ctx, result.pid)
				continue
			}
			resolved := make([]resolvedColumn, len(result.sidecars))
			seen := make(map[requestedDataColumn]struct{}, len(result.sidecars))
			validResponse, unverifiedSignatureMismatch := true, false
			for i, sidecar := range result.sidecars {
				if sidecar == nil {
					validResponse = false
					break
				}
				slot, blockRoot, ok := d.resolveColumnSidecarSlotAndRoot(sidecar)
				if !ok {
					validResponse = false
					break
				}
				key := requestedDataColumn{slot: slot, blockRoot: blockRoot, index: sidecar.Index}
				if _, ok := result.requested[key]; !ok {
					validResponse = false
					break
				}
				metadata := req.recovery(blockRoot)
				if sidecar.Version() < clparams.GloasVersion && metadata != nil && sidecar.SignedBlockHeader.Signature != metadata.signature {
					unverifiedSignatureMismatch = true
				}
				if _, duplicate := seen[key]; duplicate {
					validResponse = false
					break
				}
				seen[key] = struct{}{}
				resolved[i] = resolvedColumn{slot: slot, blockRoot: blockRoot}
			}
			if !validResponse {
				log.Debug("rejecting malformed, schema-inconsistent, or unrequested column response", "pid", result.pid)
				d.rpc.BanPeerForInvalidData(ctx, result.pid)
				continue
			}
			if unverifiedSignatureMismatch {
				// Backfill stores blocks without verifying their signature, so the stored one may be the forged side.
				log.Debug("rejecting column response with a signature that differs from the stored block", "pid", result.pid)
				if slices.ContainsFunc(result.sidecars, invalidFuluSidecar) {
					d.rpc.BanPeerForInvalidData(ctx, result.pid)
					continue
				}
				d.rpc.BanPeer(result.pid)
			}
			var wg sync.WaitGroup
			stored := make([]bool, len(result.sidecars))
			for i, sidecar := range result.sidecars {
				if unverifiedSignatureMismatch && sidecar.Version() < clparams.GloasVersion {
					continue
				}
				wg.Go(func() {
					slot, blockRoot := resolved[i].slot, resolved[i].blockRoot
					isGloasSidecar := sidecar.Version() >= clparams.GloasVersion
					defer func() {
						// check if need to schedule recover whenever we download a column sidecar
						if needToRecoverBlobs && d.IsColumnOverHalf(slot, blockRoot) {
							req.removeBlock(slot, blockRoot)
							if err := d.tryScheduleRecover(slot, blockRoot, req.recovery(blockRoot)); err != nil {
								log.Debug("failed to schedule recover", "err", err)
							}
						}
					}()

					columnIndex := sidecar.Index
					columnData := sidecar
					exist, err := d.columnStorage.ColumnSidecarExists(ctx, slot, blockRoot, int64(columnIndex))
					if err != nil {
						log.Debug("failed to check if column sidecar exists", "err", err)
						return
					}
					if exist {
						req.removeColumn(slot, blockRoot, columnIndex)
						return
					}
					blobParameters := d.beaconConfig.GetBlobParameters(slot / d.beaconConfig.SlotsPerEpoch)
					if sidecar.Column.Len() > int(blobParameters.MaxBlobsPerBlock) {
						log.Warn("invalid column sidecar length", "blockRoot", blockRoot, "columnIndex", sidecar.Index, "columnLen", sidecar.Column.Len())
						d.rpc.BanPeerForInvalidData(ctx, result.pid)
						return
					}

					// [Modified in Gloas:EIP7732] Version-aware verification
					if isGloasSidecar {
						// GLOAS: kzg_commitments come from block
						kzgCommitments, err := d.getKzgCommitmentsForGloas(ctx, blockRoot)
						if err != nil {
							log.Debug("failed to get kzg commitments for GLOAS", "err", err, "blockRoot", blockRoot)
							return
						}
						if !VerifyDataColumnSidecarWithCommitments(sidecar, kzgCommitments) {
							log.Debug("failed to verify column sidecar (GLOAS)", "blockRoot", blockRoot, "columnIndex", sidecar.Index)
							d.rpc.BanPeerForInvalidData(ctx, result.pid)
							return
						}
						if !VerifyDataColumnSidecarKZGProofsWithCommitments(sidecar, kzgCommitments) {
							log.Debug("failed to verify column sidecar kzg proofs (GLOAS)", "blockRoot", blockRoot, "columnIndex", sidecar.Index)
							d.rpc.BanPeerForInvalidData(ctx, result.pid)
							return
						}
					} else {
						// Fulu: kzg_commitments are in the sidecar
						if !VerifyDataColumnSidecar(sidecar) {
							log.Debug("failed to verify column sidecar", "blockRoot", blockRoot, "columnIndex", sidecar.Index)
							d.rpc.BanPeerForInvalidData(ctx, result.pid)
							return
						}
						if !VerifyDataColumnSidecarInclusionProof(sidecar) {
							log.Debug("failed to verify column sidecar inclusion proof", "blockRoot", blockRoot, "columnIndex", sidecar.Index)
							d.rpc.BanPeerForInvalidData(ctx, result.pid)
							return
						}
						if !VerifyDataColumnSidecarKZGProofs(sidecar) {
							log.Debug("failed to verify column sidecar kzg proofs", "blockRoot", blockRoot, "columnIndex", sidecar.Index)
							d.rpc.BanPeerForInvalidData(ctx, result.pid)
							return
						}
					}
					// save the sidecar to the column storage
					if err := d.columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(columnIndex), columnData); err != nil {
						log.Debug("failed to write column sidecar", "err", err)
						return
					}
					stored[i] = true
					// done. remove the column from the download table
					req.removeColumn(slot, blockRoot, columnIndex)
				})
			}
			wg.Wait()
			d.publishFetchedColumns(ctx, result.sidecars, resolved, stored)
			// check if there are any remaining requests and send again if there are
			if req.remainingEntriesCount() == 0 {
				break mainloop
			}
		}
	}
}

// publishInBackground publishes sidecars of one block on a context that outlives ctx.
func (d *peerdas) publishInBackground(ctx context.Context, sidecars []*cltypes.DataColumnSidecar) {
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.slotDuration())
		defer cancel()
		d.publishColumns(ctx, sidecars)
	}()
}

func (d *peerdas) writeColumnSidecarsBatched(ctx context.Context, slot uint64, blockRoot common.Hash, sidecars []*cltypes.DataColumnSidecar) (failed map[uint64]bool, err error) {
	batchErr := d.columnStorage.WriteColumnSidecarsBatch(ctx, blockRoot, sidecars)
	if batchErr == nil {
		return nil, nil
	}
	var firstSingleErr error
	for _, sidecar := range sidecars {
		if singleErr := d.columnStorage.WriteColumnSidecars(ctx, blockRoot, int64(sidecar.Index), sidecar); singleErr != nil {
			if failed == nil {
				failed = make(map[uint64]bool)
				firstSingleErr = singleErr
			}
			failed[sidecar.Index] = true
		}
	}
	if failed != nil {
		return failed, fmt.Errorf("%w (after a failed batch write: %w)", firstSingleErr, batchErr)
	}
	log.Warn("[peerdas] batched data column write failed, the columns were written one at a time", "slot", slot, "blockRoot", blockRoot, "columnCount", len(sidecars), "err", batchErr)
	return nil, nil
}

// publishFetchedColumns publishes the custody columns one peer response stored for a recent block, one call per block
// root. Older blocks are left to the peers that hold them, and backfilled blocks have an unverified signature.
func (d *peerdas) publishFetchedColumns(ctx context.Context, sidecars []*cltypes.DataColumnSidecar, resolved []resolvedColumn, stored []bool) {
	if d.publishColumns == nil || d.IsArchivedMode() {
		return
	}
	currentSlot := d.ethClock.GetCurrentSlot()
	byBlock := make(map[resolvedColumn][]*cltypes.DataColumnSidecar)
	for i, sidecar := range sidecars {
		block := resolved[i]
		if stored[i] && (block.slot == currentSlot || currentSlot > 0 && block.slot == currentSlot-1) && d.blocksToCheckSync.canPublish(block.blockRoot, sidecar) {
			byBlock[block] = append(byBlock[block], sidecar)
		}
	}
	for block, blockSidecars := range byBlock {
		// Publishing marks the columns as seen, so gossip copies no longer reach the recovery trigger.
		if err := d.TryScheduleRecover(block.slot, block.blockRoot); err != nil {
			log.Warn("failed to schedule blob recovery after the column sync", "slot", block.slot, "blockRoot", block.blockRoot, "err", err)
		}
		log.Debug("scheduled publication of columns fetched by root", "slot", block.slot, "blockRoot", block.blockRoot, "columns", len(blockSidecars))
		d.publishInBackground(ctx, blockSidecars)
	}
}

// resolveColumnSidecarSlotAndRoot rejects malformed sidecars and response fork versions that are not active at the claimed slot.
func (d *peerdas) resolveColumnSidecarSlotAndRoot(sidecar *cltypes.DataColumnSidecar) (slot uint64, blockRoot common.Hash, ok bool) {
	if sidecar.Version() >= clparams.GloasVersion {
		if d.beaconConfig.GetCurrentStateVersion(sidecar.Slot/d.beaconConfig.SlotsPerEpoch) != sidecar.Version() {
			return 0, common.Hash{}, false
		}
		return sidecar.Slot, sidecar.BeaconBlockRoot, true
	}
	header := sidecar.SignedBlockHeader
	if header == nil || header.Header == nil {
		return 0, common.Hash{}, false
	}
	if d.beaconConfig.GetCurrentStateVersion(header.Header.Slot/d.beaconConfig.SlotsPerEpoch) != sidecar.Version() {
		return 0, common.Hash{}, false
	}
	root, err := header.Header.HashSSZ()
	if err != nil {
		return 0, common.Hash{}, false
	}
	return header.Header.Slot, root, true
}

type downloadTableEntry struct {
	blockRoot common.Hash
	slot      uint64
}

type requestedDataColumn struct {
	slot      uint64
	blockRoot common.Hash
	index     uint64
}

func requestedDataColumnsForPayload(requested map[requestedDataColumn]struct{}, payload *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier]) map[requestedDataColumn]struct{} {
	type identity struct {
		blockRoot common.Hash
		index     uint64
	}
	selected := make(map[identity]struct{})
	if payload != nil {
		payload.Range(func(_ int, id *cltypes.DataColumnsByRootIdentifier, _ int) bool {
			id.Columns.Range(func(_ int, column uint64, _ int) bool {
				selected[identity{blockRoot: id.BlockRoot, index: column}] = struct{}{}
				return true
			})
			return true
		})
	}
	filtered := make(map[requestedDataColumn]struct{}, len(selected))
	for column := range requested {
		if _, ok := selected[identity{blockRoot: column.blockRoot, index: column.index}]; ok {
			filtered[column] = struct{}{}
		}
	}
	return filtered
}

// downloadRequest is used to track the download progress of the column sidecars
type downloadRequest struct {
	beaconConfig       *clparams.BeaconChainConfig
	tableMutex         sync.RWMutex
	downloadTable      map[downloadTableEntry]map[uint64]bool
	recoveryDetails    map[common.Hash]*blobRecoveryMetadata
	validatedBlobCount map[common.Hash]uint32
}

// [Modified in Gloas:EIP7732] Changed from []*SignedBlindedBeaconBlock to []ColumnSyncableSignedBlock
func initializeDownloadRequest(
	blocks []cltypes.ColumnSyncableSignedBlock,
	beaconConfig *clparams.BeaconChainConfig,
	columnStorage blob_storage.DataColumnStorage,
	expectedColumns map[cltypes.CustodyIndex]bool,
) (*downloadRequest, error) {
	details := make([]*blobRecoveryMetadata, 0, len(blocks))
	for _, block := range blocks {
		if block.Version() < clparams.FuluVersion {
			continue
		}
		kzgCommitments := block.GetBlobKzgCommitments()
		if kzgCommitments == nil || kzgCommitments.Len() == 0 {
			continue
		}

		blockRoot, err := block.BlockHashSSZ()
		if err != nil {
			return nil, err
		}
		metadata, err := newBlobRecoveryMetadata(block, blockRoot)
		if err != nil {
			return nil, err
		}
		details = append(details, metadata)
	}
	return initializeDownloadRequestFromRecoveryDetails(details, nil, beaconConfig, columnStorage, expectedColumns)
}

func initializeDownloadRequestFromRecoveryDetails(
	details []*blobRecoveryMetadata,
	validatedBlobCounts map[common.Hash]uint32,
	beaconConfig *clparams.BeaconChainConfig,
	columnStorage blob_storage.DataColumnStorage,
	expectedColumns map[cltypes.CustodyIndex]bool,
) (*downloadRequest, error) {
	downloadTable := make(map[downloadTableEntry]map[uint64]bool)
	recoveryDetails := make(map[common.Hash]*blobRecoveryMetadata, len(details))
	requestValidatedCounts := make(map[common.Hash]uint32, len(details))
	for _, metadata := range details {
		if metadata == nil {
			continue
		}
		recoveryDetails[metadata.blockRoot] = metadata
		requestValidatedCounts[metadata.blockRoot] = validatedBlobCounts[metadata.blockRoot]

		// get the existing columns from the column storage
		existingColumns, err := columnStorage.GetSavedColumnIndex(context.Background(), metadata.slot, metadata.blockRoot)
		if err != nil {
			return nil, err
		}
		existingColumnsMap := make(map[uint64]bool)
		for _, column := range existingColumns {
			existingColumnsMap[column] = true
		}

		if _, ok := downloadTable[downloadTableEntry{
			blockRoot: metadata.blockRoot,
			slot:      metadata.slot,
		}]; !ok {
			table := make(map[uint64]bool)
			for column := range expectedColumns {
				if !existingColumnsMap[column] {
					table[column] = true
				}
			}
			if len(table) > 0 {
				downloadTable[downloadTableEntry{
					blockRoot: metadata.blockRoot,
					slot:      metadata.slot,
				}] = table
			}
		}
	}
	return &downloadRequest{
		beaconConfig:       beaconConfig,
		downloadTable:      downloadTable,
		recoveryDetails:    recoveryDetails,
		validatedBlobCount: requestValidatedCounts,
	}, nil
}

func (d *downloadRequest) recovery(blockRoot common.Hash) *blobRecoveryMetadata {
	return d.recoveryDetails[blockRoot]
}

func (d *downloadRequest) blobCountNeedsValidation(blockRoot common.Hash, count uint32) bool {
	d.tableMutex.RLock()
	defer d.tableMutex.RUnlock()
	return d.validatedBlobCount[blockRoot] != count
}

func (d *downloadRequest) updateValidatedBlobCount(blockRoot common.Hash, count uint32) {
	d.tableMutex.Lock()
	defer d.tableMutex.Unlock()
	d.validatedBlobCount[blockRoot] = count
}

func (d *downloadRequest) remainingEntries() []downloadTableEntry {
	d.tableMutex.RLock()
	defer d.tableMutex.RUnlock()
	remaining := make([]downloadTableEntry, 0, len(d.downloadTable))
	for entry := range d.downloadTable {
		remaining = append(remaining, entry)
	}
	return remaining
}

func (d *downloadRequest) remainingEntriesCount() int {
	d.tableMutex.RLock()
	defer d.tableMutex.RUnlock()
	return len(d.downloadTable)
}

func (d *downloadRequest) removeColumn(slot uint64, blockRoot common.Hash, columnIndex uint64) {
	d.tableMutex.Lock()
	defer d.tableMutex.Unlock()
	entry := downloadTableEntry{
		blockRoot: blockRoot,
		slot:      slot,
	}
	delete(d.downloadTable[entry], columnIndex)
	if len(d.downloadTable[entry]) == 0 {
		delete(d.downloadTable, entry)
	}
}

func (d *downloadRequest) removeBlock(slot uint64, blockRoot common.Hash) {
	d.tableMutex.Lock()
	defer d.tableMutex.Unlock()
	delete(d.downloadTable, downloadTableEntry{
		blockRoot: blockRoot,
		slot:      slot,
	})
}

func (d *downloadRequest) requestData() (*solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier], map[requestedDataColumn]struct{}) {
	payload := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](int(d.beaconConfig.MaxRequestBlocksDeneb))
	requested := make(map[requestedDataColumn]struct{})

	d.tableMutex.RLock()
	defer d.tableMutex.RUnlock()
	for entry, columns := range d.downloadTable {
		id := &cltypes.DataColumnsByRootIdentifier{
			BlockRoot: entry.blockRoot,
			Columns:   solid.NewUint64ListSSZ(int(d.beaconConfig.NumberOfColumns)),
		}
		for column := range columns {
			id.Columns.Append(column)
			requested[requestedDataColumn{slot: entry.slot, blockRoot: entry.blockRoot, index: column}] = struct{}{}
		}
		if id.Columns.Length() > 0 {
			payload.Append(id)
		}
	}
	return payload, requested
}

// columnSyncBlock retains only what column verification and recovery need across retries.
type columnSyncBlock struct {
	version     clparams.StateVersion
	slot        uint64
	root        common.Hash
	commitments *solid.ListSSZ[*cltypes.KZGCommitment]
	signature   common.Bytes96
}

func (b *columnSyncBlock) Version() clparams.StateVersion {
	return b.version
}

func (b *columnSyncBlock) GetSlot() uint64 {
	return b.slot
}

func (b *columnSyncBlock) BlockHashSSZ() ([32]byte, error) {
	return b.root, nil
}

func (b *columnSyncBlock) GetBlobKzgCommitments() *solid.ListSSZ[*cltypes.KZGCommitment] {
	return b.commitments
}

func (b *columnSyncBlock) BlockSignature() common.Bytes96 {
	return b.signature
}

func newColumnSyncBlock(block cltypes.ColumnSyncableSignedBlock, root common.Hash) columnSyncBlock {
	return columnSyncBlock{
		version: block.Version(), slot: block.GetSlot(), root: root, signature: block.BlockSignature(),
		commitments: block.GetBlobKzgCommitments(),
	}
}

func (d *peerdas) SyncColumnDataLater(block *cltypes.SignedBeaconBlock) error {
	if block.Version() < clparams.FuluVersion {
		return nil
	}
	// [Modified in Gloas:EIP7732] Use GetBlobKzgCommitments() which is version-aware
	// For GLOAS, commitments are in SignedExecutionPayloadBid.Message
	kzgCommitments := block.GetBlobKzgCommitments()
	if kzgCommitments == nil || kzgCommitments.Len() == 0 {
		return nil
	}
	blockRoot, err := block.BlockHashSSZ()
	if err != nil {
		return err
	}
	// Gossip gets its grace from the later of the slot start and now: a Gloas root is queued
	// mid-slot, when its envelope is processed and its columns are still arriving.
	start := time.Now()
	if slotStart := d.ethClock.GetSlotTime(block.Block.Slot); slotStart.After(start) {
		start = slotStart
	}
	entry := newColumnSyncBlock(block, blockRoot)
	entry.commitments = kzgCommitments.CopyWithoutRoots()
	d.blocksToCheckSync.add(blockRoot, &entry, start.Add(d.deferredColumnSyncDelay(block)))
	return nil
}

func (d *peerdas) SyncColumnDataBeforeEnvelope(block *cltypes.SignedBeaconBlock, blockRoot common.Hash) {
	kzgCommitments := block.GetBlobKzgCommitments()
	if kzgCommitments == nil || kzgCommitments.Len() == 0 {
		return
	}
	slot := block.Block.Slot
	start := d.ethClock.GetSlotTime(slot).Add(time.Duration(d.payloadDueMs()) * time.Millisecond)
	if now := time.Now(); now.After(start) {
		start = now
	}
	firstAttempt, slotEnd := start.Add(d.deferredColumnSyncDelay(block)), d.ethClock.GetSlotTime(slot+1)
	if firstAttempt.Before(slotEnd) {
		entry := newColumnSyncBlock(block, blockRoot)
		d.blocksToCheckSync.addUntil(blockRoot, &entry, firstAttempt, slotEnd)
	}
}

// deferredColumnSync is a block queued for the column sync worker, with its retry state.
type deferredColumnSync struct {
	// Backfill alone never publishes. A mixed Fulu root still needs the live signature.
	backfillOnly bool
	block        cltypes.ColumnSyncableSignedBlock
	attempts     int
	nextAttempt  time.Time
	expires      time.Time
	inFlight     bool
	// superseded marks a running round that started before a live request took the root over.
	// Its result does not count against the live request.
	superseded bool
	// atMaxBackoff marks a root retried once per maximum backoff, which may never complete.
	atMaxBackoff bool
	// storageRetry marks a root deferred by retryLater, which keeps it out of the recovery hold.
	storageRetry bool
	// prioritised marks a root whose first attempt a recovery already waited for.
	prioritised bool
}

// deferredColumnSyncs holds the roots whose columns gossip did not deliver. A failed round grows
// a root's backoff by one slot, up to an epoch. The zero value is ready to use.
type deferredColumnSyncs struct {
	mu      sync.Mutex
	entries map[common.Hash]*deferredColumnSync
	wake    chan struct{}
}

func (q *deferredColumnSyncs) add(root common.Hash, block cltypes.ColumnSyncableSignedBlock, firstAttempt time.Time) {
	q.addUntil(root, block, firstAttempt, time.Time{})
}

func (q *deferredColumnSyncs) addUntil(root common.Hash, block cltypes.ColumnSyncableSignedBlock, firstAttempt, expires time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.entries == nil {
		q.entries = map[common.Hash]*deferredColumnSync{}
	}
	_, backfill := block.(*backfillColumnBlock)
	e := q.entries[root]
	if e == nil {
		q.entries[root] = &deferredColumnSync{block: block, backfillOnly: backfill, nextAttempt: firstAttempt, expires: expires}
		return
	}
	if !expires.IsZero() {
		return
	}
	if !e.expires.IsZero() || e.backfillOnly && !backfill {
		// A live request gets its own retry budget, even if a backfill round is still running.
		if e.nextAttempt.Before(firstAttempt) {
			firstAttempt = e.nextAttempt
		}
		*e = deferredColumnSync{block: e.block, nextAttempt: firstAttempt, inFlight: e.inFlight, superseded: e.inFlight}
	}
	// Keep the verified live signature and the backfill's evidence of a stored
	// payload. The new block pointer invalidates scans of an earlier custody set.
	_, hadBackfill := e.block.(*backfillColumnBlock)
	if !e.backfillOnly && (hadBackfill || backfill) {
		if backfill {
			block = e.block
		}
		block = &backfillColumnBlock{newColumnSyncBlock(block, root)}
	}
	e.block = block
}

func (e *deferredColumnSync) endRound() (superseded bool) {
	superseded = e.superseded
	e.inFlight, e.superseded = false, false
	return superseded
}

func (q *deferredColumnSyncs) startIfCurrent(root common.Hash, block cltypes.ColumnSyncableSignedBlock) (*deferredColumnSync, time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if e == nil || e.block != block {
		return nil, time.Time{}
	}
	e.inFlight = true
	return e, e.expires
}

func (q *deferredColumnSyncs) release(round []*deferredColumnSync) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, e := range round {
		e.endRound()
	}
}

func (q *deferredColumnSyncs) due(now time.Time, serveRangeStart uint64) ([]common.Hash, []cltypes.ColumnSyncableSignedBlock) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var roots []common.Hash
	var blocks []cltypes.ColumnSyncableSignedBlock
	for root, e := range q.entries {
		slot := e.block.GetSlot()
		if slot < serveRangeStart {
			log.Debug("[syncColumnDataWorker] block left the data-column serve range, removing from sync queue", "slot", slot, "blockRoot", root)
			delete(q.entries, root)
			continue
		}
		if !e.expires.IsZero() && !now.Before(e.expires) {
			log.Debug("[syncColumnDataWorker] the slot of the block ended before its envelope was checked, removing from sync queue", "slot", slot, "blockRoot", root)
			delete(q.entries, root)
			continue
		}
		if !e.inFlight && !now.Before(e.nextAttempt) {
			roots = append(roots, root)
			blocks = append(blocks, e.block)
		}
	}
	return roots, blocks
}

// failed records a round that left columns missing and grows the backoff, capped at
// maxBackoffSlots. A superseded round releases the download without deferring the live request.
func (q *deferredColumnSyncs) failed(root common.Hash, now time.Time, slot time.Duration, maxBackoffSlots uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if e == nil || e.endRound() {
		return false
	}
	e.attempts++
	backoffSlots := min(uint64(e.attempts), maxBackoffSlots)
	e.nextAttempt = now.Add(slot * time.Duration(backoffSlots))
	e.atMaxBackoff = backoffSlots == maxBackoffSlots
	return e.atMaxBackoff
}

// retryLater defers a root by one slot without counting an attempt, for a local storage error.
func (q *deferredColumnSyncs) retryLater(root common.Hash, block cltypes.ColumnSyncableSignedBlock, now time.Time, slot time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if e := q.entries[root]; e != nil {
		e.endRound()
		if e.block != block {
			return
		}
		e.nextAttempt = now.Add(slot)
		e.storageRetry = true
	}
}

func (e *deferredColumnSync) holdable() (hold bool, blobs int) {
	if e == nil || !e.expires.IsZero() || e.backfillOnly || e.prioritised || e.storageRetry || e.attempts > 0 {
		return false, 0
	}
	blobs = e.block.GetBlobKzgCommitments().Len()
	return blobs >= blobRecoveryHoldMinBlobs, blobs
}

// holdable reports whether prioritiseFirstAttempt would hold a recovery of root, without changing the queue.
func (q *deferredColumnSyncs) holdable(root common.Hash) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	hold, _ := q.entries[root].holdable()
	return hold
}

// prioritiseFirstAttempt reports whether a recovery missing columns of root should hold for the by-root sync, which it
// does once per queued root, when the root is holdable. A first attempt that has not started moves to now and wakes the
// worker.
func (q *deferredColumnSyncs) prioritiseFirstAttempt(root common.Hash, now time.Time) (hold, moved bool, blobs int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if hold, blobs = e.holdable(); !hold {
		return false, false, blobs
	}
	e.prioritised = true
	if e.inFlight {
		return true, false, blobs
	}
	if moved = e.nextAttempt.After(now); moved {
		e.nextAttempt = now
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true, moved, blobs
}

// activeLen counts the roots below the maximum backoff, which are retried at least once an epoch.
func (q *deferredColumnSyncs) activeLen() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, e := range q.entries {
		if !e.atMaxBackoff {
			n++
		}
	}
	return n
}

func (q *deferredColumnSyncs) canPublish(root common.Hash, sidecar *cltypes.DataColumnSidecar) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if e == nil {
		return true
	}
	if e.backfillOnly {
		return false
	}
	// A live request can join after the download captured an unverified backfill signature.
	return sidecar.Version() >= clparams.GloasVersion || sidecar.SignedBlockHeader.Signature == e.block.BlockSignature()
}

// failed already released this round. A newer download may own the root
// by the time the canonical check finishes, even for the same snapshot.
func (q *deferredColumnSyncs) forgetAtCap(root common.Hash, block cltypes.ColumnSyncableSignedBlock, nonCanonical bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if e == nil || e.inFlight || e.block != block || !e.atMaxBackoff || (!e.backfillOnly && !nonCanonical) {
		return false
	}
	delete(q.entries, root)
	return true
}

func (q *deferredColumnSyncs) forgetIfCurrent(root common.Hash, block cltypes.ColumnSyncableSignedBlock) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := q.entries[root]
	if e == nil {
		return false
	}
	if e.block != block {
		e.endRound()
		return false
	}
	delete(q.entries, root)
	return true
}

func (d *peerdas) slotDuration() time.Duration {
	return time.Duration(d.beaconConfig.SecondsPerSlot) * time.Second
}

func (d *peerdas) payloadDueMs() uint64 {
	return d.beaconConfig.BpsToMs(d.beaconConfig.PayloadDueBps)
}

// deferredColumnSyncDelay is how long gossip gets before missing columns are requested. A
// custody node gets the custody grace; an archive node recovers from half the columns and gives
// in-flight gossip a full slot instead.
func (d *peerdas) deferredColumnSyncDelay(block cltypes.ColumnSyncableSignedBlock) time.Duration {
	if d.IsArchivedMode() {
		return d.slotDuration()
	}
	return d.custodyGrace(block.Version() >= clparams.GloasVersion)
}

// custodyGrace is half the window in which a custody node needs every custody column; the by-root
// fetch gets the other half. Before Gloas the columns decide whether the node attests to the
// block, so the window ends at the attestation deadline.
func (d *peerdas) custodyGrace(gloas bool) time.Duration {
	cfg := d.beaconConfig
	if !gloas {
		return time.Duration(cfg.AttestationDueMs(false)) * time.Millisecond / 2
	}
	payloadDueMs := d.payloadDueMs()
	return time.Duration(cfg.PayloadAttestationDueMs()-min(payloadDueMs, cfg.PayloadAttestationDueMs())) * time.Millisecond / 2
}

// deferredColumnSyncTick bounds how late a due root is picked up to a quarter of the shortest
// custody grace, so the by-root fetch keeps most of its half of the window.
func (d *peerdas) deferredColumnSyncTick() time.Duration {
	grace := min(d.custodyGrace(false), d.custodyGrace(true))
	return min(max(grace/4, deferredColumnSyncMinTick), deferredColumnSyncMaxTick)
}

// stillCanonical reports whether root may still be canonical at slot. The beacon indices cover
// the head chain only, so a slot above their head is undecided and keeps the root, as does a
// missing or unreadable index.
func (d *peerdas) stillCanonical(ctx context.Context, slot uint64, root common.Hash) bool {
	if d.indiciesDB == nil {
		return true
	}
	canonical := true
	if err := d.indiciesDB.View(ctx, func(tx kv.Tx) error {
		headSlot, _, err := beacon_indicies.ReadCanonicalHead(tx)
		if err != nil || slot > headSlot {
			return err
		}
		canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return err
		}
		canonical = canonicalRoot == root
		return nil
	}); err != nil {
		log.Debug("[syncColumnDataWorker] failed to read the canonical chain, keeping the root", "slot", slot, "blockRoot", root, "err", err)
		return true
	}
	return canonical
}

// columnSyncRoundFailed records a round that left a root's columns missing. A root whose backoff
// reached an epoch is kept while it is canonical, since nothing in this queue re-queues it; a later
// SyncColumnDataLater can, for example for a parked Gloas envelope. A root that is not canonical,
// such as an orphaned block nobody serves, is given up. Backfill-only roots also stop at the cap.
func (d *peerdas) columnSyncRoundFailed(ctx context.Context, root common.Hash, block cltypes.ColumnSyncableSignedBlock, now time.Time) {
	if !d.blocksToCheckSync.failed(root, now, d.slotDuration(), d.beaconConfig.SlotsPerEpoch) {
		return
	}
	slot := block.GetSlot()
	switch {
	case d.blocksToCheckSync.forgetAtCap(root, block, false):
		log.Warn("[custodyBackfill] peers did not serve the custody columns, giving up the block", "slot", slot, "blockRoot", root)
	case !d.stillCanonical(ctx, slot, root) && d.blocksToCheckSync.forgetAtCap(root, block, true):
		log.Debug("[syncColumnDataWorker] column data still missing for a non-canonical block, removing from sync queue", "slot", slot, "blockRoot", root)
	}
}

func (d *peerdas) downloadDeferredColumns(ctx context.Context, blocks []cltypes.ColumnSyncableSignedBlock) {
	var err error
	if d.IsArchivedMode() {
		err = d.DownloadColumnsAndRecoverBlobs(ctx, blocks)
	} else {
		err = d.DownloadOnlyCustodyColumns(ctx, blocks)
	}
	if err != nil {
		log.Warn("[syncColumnDataWorker] failed to download column data", "blocks_count", len(blocks), "err", err)
	}
}

func (d *peerdas) syncColumnDataUntil(ctx context.Context, round []*deferredColumnSync, blocks []cltypes.ColumnSyncableSignedBlock, expires time.Time) {
	defer d.blocksToCheckSync.release(round)
	roundCtx, cancel := context.WithDeadline(ctx, expires)
	defer cancel()
	d.downloadDeferredColumns(roundCtx, blocks)
}

// syncColumnDataWorker fetches the custody columns gossip did not deliver. Download rounds run
// off the ticker with a per-root in-flight marker, so one root nobody serves cannot stall the
// others.
func (d *peerdas) syncColumnDataWorker(ctx context.Context) {
	ticker := time.NewTicker(d.deferredColumnSyncTick())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-d.blocksToCheckSync.wake:
		}
		now := time.Now()
		serveRangeStart := d.beaconConfig.DataColumnSidecarServeRangeStartSlot(d.ethClock.GetCurrentSlot())
		dueRoots, due := d.blocksToCheckSync.due(now, serveRangeStart)
		// A finalized EMPTY decision needs no peers. Custody backfill
		// follows stored payloads and has its own retry limit.
		n := 0
		for i, block := range due {
			root := dueRoots[i]
			if _, backfill := block.(*backfillColumnBlock); !backfill && block.Version() >= clparams.GloasVersion && d.forkChoice != nil && d.forkChoice.IsFinalizedPayloadEmpty(root, block.GetSlot()) {
				d.blocksToCheckSync.forgetIfCurrent(root, block)
				continue
			}
			dueRoots[n], due[n] = root, block
			n++
		}
		if n == 0 {
			continue
		}
		// Without peers nothing can be downloaded, so the availability scan waits as well.
		if d.rpc != nil {
			peersCount, err := d.rpc.Peers()
			if err != nil {
				log.Warn("[syncColumnDataWorker] failed to get peers count", "err", err)
				continue
			}
			if peersCount == 0 {
				log.Trace("[syncColumnDataWorker] no peers available, deferring column sync")
				continue
			}
		}
		blocks := []cltypes.ColumnSyncableSignedBlock{}
		roots := []common.Hash{}
		var early []*deferredColumnSync
		var earlyBlocks []cltypes.ColumnSyncableSignedBlock
		var slotEnd time.Time
		for i, root := range dueRoots[:n] {
			block := due[i]
			available, err := d.IsDataAvailable(block.GetSlot(), root)
			switch {
			case err != nil:
				log.Warn("[syncColumnDataWorker] failed to check if data is available", "slot", block.GetSlot(), "blockRoot", root, "err", err)
				d.blocksToCheckSync.retryLater(root, block, now, d.slotDuration())
			case available:
				if d.blocksToCheckSync.forgetIfCurrent(root, block) {
					log.Trace("[syncColumnDataWorker] column data is already available, removing from sync queue", "slot", block.GetSlot(), "blockRoot", root)
				}
			default:
				e, expires := d.blocksToCheckSync.startIfCurrent(root, block)
				if e == nil {
					continue
				}
				if !expires.IsZero() {
					early, earlyBlocks, slotEnd = append(early, e), append(earlyBlocks, block), expires
					continue
				}
				blocks = append(blocks, block)
				roots = append(roots, root)
			}
		}
		if len(early) > 0 {
			go d.syncColumnDataUntil(ctx, early, earlyBlocks, slotEnd)
		}
		if len(blocks) == 0 {
			continue
		}
		log.Debug("[syncColumnDataWorker] syncing column data", "blocks_count", len(blocks))
		go func() {
			roundCtx, cancel := context.WithTimeout(ctx, d.slotDuration())
			defer cancel()
			d.downloadDeferredColumns(roundCtx, blocks)
			for i, root := range roots {
				available, err := d.IsDataAvailable(blocks[i].GetSlot(), root)
				if err != nil {
					log.Warn("[syncColumnDataWorker] failed to check if data is available", "slot", blocks[i].GetSlot(), "blockRoot", root, "err", err)
					d.blocksToCheckSync.retryLater(root, blocks[i], time.Now(), d.slotDuration())
					continue
				}
				if !available {
					// The round's own context has expired by then, so the canonical check uses the worker's.
					d.columnSyncRoundFailed(ctx, root, blocks[i], time.Now())
					continue
				}
				if d.blocksToCheckSync.forgetIfCurrent(root, blocks[i]) {
					log.Debug("[syncColumnDataWorker] column data is synced, removing from sync queue", "slot", blocks[i].GetSlot(), "blockRoot", root)
				}
			}
		}()
	}
}

// invalidFuluSidecar reports a pre-Gloas sidecar whose structure or proofs fail on their own, without the stored block.
func invalidFuluSidecar(sidecar *cltypes.DataColumnSidecar) bool {
	return sidecar.Version() < clparams.GloasVersion &&
		(!VerifyDataColumnSidecar(sidecar) || !VerifyDataColumnSidecarInclusionProof(sidecar) || !VerifyDataColumnSidecarKZGProofs(sidecar))
}
