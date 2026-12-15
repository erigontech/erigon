// Copyright 2022 The Erigon Authors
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

package txpool

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/chansync"
	goethkzg "github.com/crate-crypto/go-eth-kzg"
	mapset "github.com/deckarep/golang-set/v2"
	"github.com/go-stack/stack"
	"github.com/google/btree"
	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/holiman/uint256"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	libkzg "github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/txnprovider"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// txMaxBroadcastSize is the max size of a transaction that will be broadcast.
// All transactions with a higher size will be announced and need to be fetched
// by the peer.
const txMaxBroadcastSize = 4 * 1024

// Bound deferred admission work and retained network payloads independently of pool capacity.
const (
	remoteTxnQueueLimit     = maxTransactionsPerPacket
	remoteTxnQueueByteLimit = 32 * 1024 * 1024
)

// Pool is interface for the transaction pool
// This interface exists for the convenience of testing, and not yet because
// there are multiple implementations
//
//go:generate mockgen -typed=true -destination=./pool_mock.go -package=txpool . Pool
type Pool interface {
	// Handle 3 main events - new remote txns from p2p, new local txns from RPC, new blocks from execution layer
	AddRemoteTxns(ctx context.Context, newTxns TxnSlots, peerID PeerID, sentry sentryproto.SentryClient)
	AddLocalTxns(ctx context.Context, newTxns TxnSlots) ([]txpoolcfg.DiscardReason, error)
	OnNewBlock(ctx context.Context, stateChanges *remoteproto.StateChangeBatch, unwindTxns, unwindBlobTxns, minedTxns TxnSlots) error
	MarkStateStale()
	// IdHashKnown check whether transaction with given Id hash is known to the pool
	IdHashKnown(tx kv.Tx, hash []byte) (bool, error)
	FilterKnownIdHashes(tx kv.Tx, hashes Hashes) (unknownHashes Hashes, err error)
	HeldOrQueuedIdHashes(tx kv.Tx, hashes Hashes) (held, queued Hashes, err error)
	PooledSenders(hashes Hashes) []accounts.Address
	RejectFramePrefix(hash common.Hash)
	Started() bool
	GetRlp(tx kv.Tx, hash []byte) ([]byte, error)
	GetBlobs(blobhashes []common.Hash) []PoolBlobBundle
	AddNewGoodPeer(sentry sentryproto.SentryClient, peerID PeerID)
	PeerDisconnected(sentry sentryproto.SentryClient, peerID PeerID)
}

var (
	_ Pool                    = (*TxPool)(nil) // compile-time interface check
	_ txnprovider.TxnProvider = (*TxPool)(nil)
)

// remoteSource keeps peer attribution when remote admission splits a batch.
type remoteSource struct {
	peerID PeerID
	sentry sentryproto.SentryClient
}

type blobCells map[common.Hash]*[goethkzg.CellsPerExtBlob]*goethkzg.Cell

func (c blobCells) add(hash common.Hash, cells *[goethkzg.CellsPerExtBlob]*goethkzg.Cell) {
	if _, ok := c[hash]; !ok && len(c) >= blobCellsCacheSize {
		return
	}
	c[hash] = cells
}

// TxPool - holds all pool-related data structures and lock-based tiny methods
// most of logic implemented by pure tests-friendly functions
//
// Run owns the remote frame worker and stops it before closing the pool database
// txpool has no DB-TX fields - "leave db transactions management to user" design
// txpool has _chainDB field - but it must maximize local state cache hit-rate - and perform minimum _chainDB transactions
type TxPool struct {
	_chainDB               kv.TemporalRoDB // remote db - use it wisely
	_stateCache            kvcache.Cache
	poolDB                 kv.RwDB
	lock                   sync.Mutex
	recentlyConnectedPeers *recentlyConnectedPeers // peers waiting for the new-peer sync
	senders                *sendersBatch
	// Batching remote transactions reduces database transactions, peer notifications,
	// and lock contention. A batch in progress still counts toward the queue limits
	// until its transactions are removed.
	unprocessedRemoteTxns   *TxnSlots
	unprocessedRemotePeers  []remoteSource      // index-aligned with unprocessedRemoteTxns
	unprocessedRemoteByHash map[string]*TxnSlot // to reject duplicates
	unprocessedRemoteBytes  uint64
	unprocessedRemoteAuths  int
	byHash                  map[string]*metaTxn                             // All pooled transactions by hash, including parked frames
	discardReasonsLRU       *simplelru.LRU[string, txpoolcfg.DiscardReason] // txn_hash => discard_reason : non-persisted
	pending                 *PendingPool
	baseFee                 *SubPool
	queued                  *SubPool
	sendersToRefreshUntil   map[uint64]uint64
	lastAnnouncedVersion    uint64
	minedBlobTxnsByBlock    map[uint64][]*metaTxn            // (blockNum => slice): cache of recently mined blobs
	minedBlobTxnsByHash     map[string]*metaTxn              // (hash => mt): map of recently mined blobs
	isLocalLRU              *simplelru.LRU[string, struct{}] // txn_hash => is_local : to restore isLocal flag of unwinded transactions
	newPendingTxns          chan Announcements               // notifications about new txns in Pending sub-pool
	all                     *BySenderAndNonce                // Ordered by sender ID, then account nonce
	deletedTxns             []*metaTxn                       // rows to delete and unused sender IDs to release at the next flush
	cfg                     txpoolcfg.Config
	chainID                 uint256.Int
	chainConfig             *chain.Config
	stateGeneration         uint64
	stateViewStale          bool
	stateBlockHash          common.Hash // Head of the pool's state view; pins frame validation to the same block
	lastSeenBlock           atomic.Uint64
	stateChanged            chansync.BroadcastCond
	lastFinalizedBlock      atomic.Uint64
	started                 atomic.Bool
	pendingBaseFee          atomic.Uint64
	pendingBlobFee          atomic.Uint64 // For gas accounting for blobs, which has its own dimension
	blockGasLimit           atomic.Uint64
	totalBlobsInPool        atomic.Uint64
	shanghaiTime            *uint64
	isPostShanghai          atomic.Bool
	cancunTime              *uint64
	isPostCancun            atomic.Bool
	pragueTime              *uint64
	isPostPrague            atomic.Bool
	osakaTime               *uint64
	isPostOsaka             atomic.Bool
	amsterdamTime           *uint64
	isPostAmsterdam         atomic.Bool
	bogotaTime              *uint64
	isPostBogota            atomic.Bool
	p2pFetcher              *Fetch
	p2pSender               *Send
	newSlotsStreams         *NewSlotsStreams
	ethBackend              remoteproto.ETHBACKENDClient
	builderNotifyNewTxns    func()
	logger                  log.Logger
	auths                   map[AuthAndNonce]*metaTxn // All authority accounts with a pooled authorization
	blobs                   *blobStore
	frameValidationGate     chan struct{}
	remoteFrames            remoteFrameQueue
	frameReservations       map[common.Address]frameReservation
	frameSignerReservations map[frameSignerShare]int
	frameProxyUsers         map[common.Address]uint64
	frameAccountsToRefresh  map[common.Address]struct{}
	frameRejections         *simplelru.LRU[string, frameRejection]

	// A sender's first accepted submission starts the dormancy timer. The pool
	// resets it when it restores one of the sender's transactions or processes
	// an account change for that sender. Further submissions
	// cannot extend the grace period for queued transactions.
	senderLastActivity   map[uint64]uint64 // sender ID → block that starts the dormancy timer for its queued transactions
	avgBlockTimeMs       atomic.Int64      // EWMA of block-to-block wall-clock interval (ms); default 12 000
	lastBlockTimestampMs atomic.Int64      // unix-ms timestamp of the last processed block

	hasUnprocessedRemoteTxns atomic.Bool // lock-free way to check if pool needs to flush buffered remote txs
}

func New(
	ctx context.Context,
	newTxns chan Announcements,
	poolDB kv.RwDB,
	chainDB kv.TemporalRoDB,
	cfg txpoolcfg.Config,
	cache kvcache.Cache,
	chainConfig *chain.Config,
	sentryClients []sentryproto.SentryClient,
	stateChangesClient StateChangesClient,
	builderNotifyNewTxns func(),
	newSlotsStreams *NewSlotsStreams,
	ethBackend remoteproto.ETHBACKENDClient,
	logger log.Logger,
	opts ...Option,
) (*TxPool, error) {
	localsHistory, err := simplelru.NewLRU[string, struct{}](10_000, nil)
	if err != nil {
		return nil, err
	}
	discardHistory, err := simplelru.NewLRU[string, txpoolcfg.DiscardReason](10_000, nil)
	if err != nil {
		return nil, err
	}
	frameRejections, err := simplelru.NewLRU[string, frameRejection](10_000, nil)
	if err != nil {
		return nil, err
	}
	remoteFrames, err := newRemoteFrameQueue()
	if err != nil {
		return nil, err
	}

	byNonce := &BySenderAndNonce{
		tree:              btree.NewG[*metaTxn](32, SortByNonceLess),
		search:            &metaTxn{TxnSlot: &TxnSlot{}},
		senderIDTxnCount:  map[uint64]int{},
		senderIDBlobCount: map[uint64]uint64{},
		senderIDFrameTxn:  map[uint64]*metaTxn{},
	}
	tracedSenders := make(map[common.Address]struct{})
	for _, sender := range cfg.TracedSenders {
		tracedSenders[common.BytesToAddress([]byte(sender))] = struct{}{}
	}

	configChainID := chainConfig.ChainID

	res := &TxPool{
		byHash:                  map[string]*metaTxn{},
		isLocalLRU:              localsHistory,
		discardReasonsLRU:       discardHistory,
		all:                     byNonce,
		recentlyConnectedPeers:  &recentlyConnectedPeers{},
		pending:                 NewPendingSubPool(PendingSubPool, cfg.PendingSubPoolLimit),
		baseFee:                 NewSubPool(BaseFeeSubPool, cfg.BaseFeeSubPoolLimit),
		queued:                  NewSubPool(QueuedSubPool, cfg.QueuedSubPoolLimit),
		sendersToRefreshUntil:   make(map[uint64]uint64),
		newPendingTxns:          newTxns,
		_stateCache:             cache,
		senders:                 newSendersBatch(tracedSenders),
		poolDB:                  poolDB,
		_chainDB:                chainDB,
		cfg:                     cfg,
		chainID:                 *configChainID,
		chainConfig:             chainConfig,
		unprocessedRemoteTxns:   &TxnSlots{},
		unprocessedRemoteByHash: map[string]*TxnSlot{},
		minedBlobTxnsByBlock:    map[uint64][]*metaTxn{},
		minedBlobTxnsByHash:     map[string]*metaTxn{},
		ethBackend:              ethBackend,
		builderNotifyNewTxns:    builderNotifyNewTxns,
		newSlotsStreams:         newSlotsStreams,
		logger:                  logger,
		auths:                   make(map[AuthAndNonce]*metaTxn),
		blobs:                   newBlobStore(),
		frameValidationGate:     make(chan struct{}, 1),
		remoteFrames:            remoteFrames,
		frameAccountsToRefresh:  make(map[common.Address]struct{}),
		frameProxyUsers:         make(map[common.Address]uint64),
		frameRejections:         frameRejections,
		senderLastActivity:      make(map[uint64]uint64),
	}
	// Seed the EWMA block time with 12 s (Ethereum mainnet slot time). The tracker adjusts
	// automatically after a few blocks, so the seed only affects the very first sweep interval.
	res.avgBlockTimeMs.Store(12_000)

	res.shanghaiTime = chainConfig.ShanghaiTime
	res.cancunTime = chainConfig.CancunTime
	res.pragueTime = chainConfig.PragueTime
	res.osakaTime = chainConfig.OsakaTime
	res.amsterdamTime = chainConfig.AmsterdamTime
	res.bogotaTime = chainConfig.BogotaTime

	res.p2pFetcher = NewFetch(ctx, sentryClients, res, stateChangesClient, poolDB, res.chainID, logger, opts...)
	res.p2pSender = NewSend(ctx, sentryClients, logger, opts...)

	return res, nil
}

func (p *TxPool) start(ctx context.Context) error {
	if p.started.Load() {
		return nil
	}

	if err := p.fromDB(ctx); err != nil {
		return fmt.Errorf("loading pool from DB: %w", err)
	}
	if p.started.CompareAndSwap(false, true) {
		p.logger.Info("[txpool] Started")
	}
	return nil
}

// MarkStateStale invalidates simulations and blocks selection and admission until
// a notification restores a usable state view.
func (p *TxPool) MarkStateStale() {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.markStateStaleLocked()
}

func (p *TxPool) markStateStaleLocked() {
	if p.stateViewStale {
		return
	}
	p.stateViewStale = true
	p.stateGeneration++
	for _, mt := range p.all.senderIDFrameTxn {
		p.parkFrameLocked(mt, "state recovery pending")
	}
	p.stateChanged.Broadcast()
	p.publishDepthMetrics()
}

var errStateViewSuperseded = errors.New("announced state version has been superseded")

// Incomplete notifications require their exact committed state: combining their
// account changes with a newer snapshot can restore values from an orphaned block.
// Wait without holding the pool lock or a database snapshot.
func beginBlockState(ctx context.Context, db kv.TemporalRoDB, changes *remoteproto.StateChangeBatch) (kv.TemporalTx, error) {
	if !changes.StateChangesIncomplete {
		return db.BeginTemporalRo(ctx)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic // caller owns the returned transaction; stale snapshots are rolled back below
		if err != nil {
			return nil, err
		}
		version, err := rawdb.GetStateVersion(tx)
		if err == nil && version == changes.StateVersionId {
			return tx, nil
		}
		tx.Rollback()
		if err != nil {
			return nil, err
		}
		if version > changes.StateVersionId {
			return nil, fmt.Errorf("%w: announced=%d committed=%d", errStateViewSuperseded, changes.StateVersionId, version)
		}
		if err := common.Sleep(waitCtx, 10*time.Millisecond); err != nil {
			return nil, fmt.Errorf("wait for announced state version %d: %w", changes.StateVersionId, err)
		}
	}
}

func (p *TxPool) OnNewBlock(ctx context.Context, stateChanges *remoteproto.StateChangeBatch, unwindTxns, unwindBlobTxns, minedTxns TxnSlots) (err error) {
	defer newBlockTimer.ObserveDuration(time.Now())
	defer func() {
		if err != nil {
			p.MarkStateStale()
		}
	}()
	p.lock.Lock()
	stateStale := p.stateViewStale
	if stateChanges.StateChangesIncomplete {
		p.markStateStaleLocked()
	}
	p.lock.Unlock()
	// A complete notification cannot repair a failed update on its own. The pool
	// needs a full refresh, without changing the batch shared with other consumers.
	if stateStale && !stateChanges.StateChangesIncomplete {
		stateChanges = proto.Clone(stateChanges).(*remoteproto.StateChangeBatch)
		stateChanges.StateChangesIncomplete = true
	}
	for _, txn := range unwindTxns.Txns {
		p.recoverAuthorizations(txn)
	}

	coreDB, cache := p.chainDB()
	coreTx, err := beginBlockState(ctx, coreDB, stateChanges)
	if err != nil {
		return err
	}
	defer coreTx.Rollback()
	cache.OnNewBlock(stateChanges)
	stateVersion, err := rawdb.GetStateVersion(coreTx)
	if err != nil {
		return err
	}

	var poolTx kv.Tx
	if p.poolDB != nil {
		poolTx, err = p.poolDB.BeginRo(ctx)
		if err != nil {
			return err
		}
		defer poolTx.Rollback()
	}

	if err := minedTxns.Valid(); err != nil {
		return err
	}

	cacheView, err := cache.View(ctx, coreTx)
	if err != nil {
		return err
	}
	frames, err := p.applyBlockUpdate(stateChanges, unwindTxns, unwindBlobTxns, minedTxns, cacheView, poolTx, stateVersion)
	if err != nil {
		return err
	}
	return p.revalidateFrames(ctx, frames.parked, frames.generation, frames.blockHash)
}

// applyBlockUpdate applies the announced state under the pool lock and returns
// revalidation work that needs frame simulation after releasing it.
func (p *TxPool) applyBlockUpdate(stateChanges *remoteproto.StateChangeBatch, unwindTxns, unwindBlobTxns, minedTxns TxnSlots,
	cacheView kvcache.CacheView, poolTx kv.Tx, stateVersion uint64,
) (frames frameRevalidationBatch, err error) {
	p.lock.Lock()
	defer p.lock.Unlock()

	block := stateChanges.ChangeBatch[len(stateChanges.ChangeBatch)-1].BlockHeight
	baseFee := stateChanges.PendingBlockBaseFee
	p.stateGeneration++
	frames.generation = p.stateGeneration
	p.stateBlockHash = common.Hash{}
	if hash := stateChanges.ChangeBatch[len(stateChanges.ChangeBatch)-1].BlockHash; hash != nil {
		p.stateBlockHash = gointerfaces.ConvertH256ToHash(hash)
	}
	frames.blockHash = p.stateBlockHash
	defer func() {
		if err != nil {
			// Selection must not observe a partially applied update after the lock is released.
			p.markStateStaleLocked()
		} else {
			p.stateViewStale = false
			if block > p.lastSeenBlock.Load() {
				p.recordBlockTime(stateChanges.StateChangesIncomplete)
			}
			p.lastSeenBlock.Store(block)
		}
		p.stateChanged.Broadcast()
	}()

	pendingPre := p.pending.Len()
	defer func() {
		p.logger.Debug("[txpool] New block", "block", block,
			"unwound", len(unwindTxns.Txns), "mined", len(minedTxns.Txns), "blockBaseFee", baseFee,
			"pending-pre", pendingPre, "pending", p.pending.Len(), "baseFee", p.baseFee.Len(), "queued", p.queued.Len(),
			"err", err)
	}()

	pendingBaseFee, baseFeeChanged := p.setBaseFee(baseFee)
	if baseFeeChanged {
		var pendingBaseFee256 uint256.Int
		pendingBaseFee256.SetUint64(pendingBaseFee)
		p.setPendingBaseFeeOnQueues(pendingBaseFee256)
	}

	pendingBlobFee := stateChanges.PendingBlobFeePerGas
	p.setBlobFee(pendingBlobFee)

	oldGasLimit := p.blockGasLimit.Swap(stateChanges.BlockGasLimit)
	if oldGasLimit != stateChanges.BlockGasLimit {
		p.all.ascendAll(func(mt *metaTxn) bool {
			p.updateGasLimitMarker(mt, stateChanges.BlockGasLimit)
			return true
		})
	}

	if err := p.senders.registerNewSenders(&minedTxns, p.logger); err != nil {
		return frames, err
	}
	defer p.forgetUnusedSenders(senderIDsOf(&minedTxns))
	if stateChanges.StateChangesIncomplete {
		// A missed unwind can leave an orphaned transaction marked as mined.
		// Check the recovered nonce state before removing pooled replacements.
		// An unused nonce alone does not establish an unwind or restore pool membership.
		minedTxns, _, err = p.partitionByNonceState(minedTxns, cacheView)
		if err != nil {
			return frames, err
		}
	}
	unwindCells := make(blobCells)
	for i, txn := range unwindBlobTxns.Txns {
		if txn.HasBlobs() {
			if poolTx == nil {
				continue
			}
			knownBlobTxn, err := p.getCachedBlobTxnLocked(poolTx, txn.IDHash[:])
			if err != nil {
				return frames, err
			}
			if knownBlobTxn != nil && p.validateBlobSidecar(knownBlobTxn.TxnSlot, unwindCells) == txpoolcfg.Success {
				unwindTxns.Append(knownBlobTxn.TxnSlot, unwindBlobTxns.Senders.At(i), false)
			}
		}
	}
	if err := p.senders.registerNewSenders(&unwindTxns, p.logger); err != nil {
		return frames, err
	}
	if stateChanges.StateChangesIncomplete {
		// A retained unwind may have been re-mined in an omitted block. Reconcile
		// its nonce before parking it, even when frame validation is unavailable.
		defer p.forgetUnusedSenders(senderIDsOf(&unwindTxns))
		var consumed TxnSlots
		consumed, unwindTxns, err = p.partitionByNonceState(unwindTxns, cacheView)
		if err != nil {
			return frames, err
		}
		for i, txn := range consumed.Txns {
			minedTxns.Append(txn, consumed.Senders.At(i), false)
		}
	}
	ordinary, unwindFrames := p.splitRestoredTxns(unwindTxns)
	unwindTxns = TxnSlots{}
	view := admissionView{state: cacheView}
	for i, txn := range ordinary.Txns {
		a := txnAdmission{txn: txn, local: ordinary.IsLocal[i]}
		if err := p.validateCandidate(&a, &view, nil, true); err != nil {
			return frames, err
		}
		if a.reason == txpoolcfg.NotSet {
			unwindTxns.Append(txn, ordinary.Senders.At(i), a.local)
		}
	}

	if dbg.AssertEnabled {
		for _, txn := range unwindTxns.Txns {
			if txn.SenderID == 0 {
				panic("onNewBlock.unwindTxns: senderID can't be zero")
			}
		}
		for _, txn := range minedTxns.Txns {
			if txn.SenderID == 0 {
				panic("onNewBlock.minedTxns: senderID can't be zero")
			}
		}
	}

	p.processMinedFinalizedBlobs(minedTxns.Txns, block, stateChanges.FinalizedBlock)

	if err := p.removeMined(p.all, minedTxns.Txns); err != nil {
		return frames, err
	}
	p.restoreFramesLocked(block, unwindFrames)

	var announcements Announcements
	announcements, err = p.addTxnsOnNewBlock(block, cacheView, stateChanges, unwindTxns, unwindCells, stateVersion)
	if err != nil {
		return frames, err
	}
	frames.parked = p.invalidateFrames(stateChanges)

	p.pending.EnforceWorstInvariants()
	p.baseFee.EnforceInvariants()
	p.queued.EnforceInvariants()
	if err := p.promote(cacheView, pendingBaseFee, pendingBlobFee, &announcements); err != nil {
		return frames, err
	}
	p.notifyPendingTxns(announcements)

	p.publishDepthMetrics()
	return frames, nil
}

func (p *TxPool) partitionByNonceState(txns TxnSlots, view kvcache.CacheView) (consumed, unconsumed TxnSlots, err error) {
	for i, txn := range txns.Txns {
		senderNonce, _, _, err := p.senders.info(view, txn.SenderID)
		if err != nil {
			return consumed, unconsumed, err
		}
		if txn.Nonce < senderNonce {
			consumed.Append(txn, txns.Senders.At(i), false)
		} else {
			unconsumed.Append(txn, txns.Senders.At(i), false)
		}
	}
	return consumed, unconsumed, nil
}

// Record only successful head advances, so retries and subscription resets do not
// become block-time samples. Incomplete batches restart the clock after catch-up.
func (p *TxPool) recordBlockTime(incomplete bool) {
	nowMs := time.Now().UnixMilli()
	if prev := p.lastBlockTimestampMs.Load(); prev > 0 && !incomplete {
		// Ignore pauses over ten minutes; the EWMA (alpha=0.1) tracks arrivals at the tip.
		if delta := nowMs - prev; delta > 0 && delta < 600_000 {
			p.avgBlockTimeMs.Store((9*p.avgBlockTimeMs.Load() + delta) / 10)
		}
	}
	p.lastBlockTimestampMs.Store(nowMs)
}

// Publish at block cadence, including parked frames as queued, as in RPC.
// Caller must hold p.lock.
func (p *TxPool) publishDepthMetrics() {
	pending, baseFee, queued := p.countContent()
	pendingSubCounter.SetInt(pending)
	basefeeSubCounter.SetInt(baseFee)
	queuedSubCounter.SetInt(queued)
}

// forgetUnusedSenders drops the id of every sender in the batch that has no
// txn left in p.all. Validation rejects a txn before it becomes a metaTxn, so
// it never enters p.deletedTxns and the flush-time eviction never sees it.
// Callers must hold p.lock.
func (p *TxPool) forgetUnusedSenders(ids []uint64) {
	for _, id := range ids {
		if p.all.hasTxns(id) {
			continue
		}
		delete(p.senderLastActivity, id)
		if addr, ok := p.senders.senderID2Addr[id]; ok {
			delete(p.senders.senderID2Addr, id)
			delete(p.senders.senderIDs, addr)
		}
	}
}

// senderIDsOf snapshots the batch's sender ids, which forgetUnusedSenders needs
// after the batch itself has been reset.
func senderIDsOf(txns *TxnSlots) []uint64 {
	ids := make([]uint64, len(txns.Txns))
	for i, txn := range txns.Txns {
		ids[i] = txn.SenderID
	}
	return ids
}

func (p *TxPool) processRemoteTxns(ctx context.Context) (err error) {
	if !p.Started() {
		return errors.New("txpool not started yet")
	}
	if !p.hasUnprocessedRemoteTxns.Load() {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, stack.Trace().String())
		}
	}()

	defer processBatchTxnsTimer.ObserveDuration(time.Now())
	_, err = p.processRemoteBatch(ctx)
	return err
}

func (p *TxPool) removeProcessedRemoteTxns(n int) {
	if n == len(p.unprocessedRemoteTxns.Txns) {
		p.unprocessedRemoteByHash = make(map[string]*TxnSlot)
		p.unprocessedRemoteBytes = 0
		p.unprocessedRemoteAuths = 0
	} else {
		for _, txn := range p.unprocessedRemoteTxns.Txns[:n] {
			delete(p.unprocessedRemoteByHash, string(txn.IDHash[:]))
			p.unprocessedRemoteBytes -= uint64(txn.Size)
			p.unprocessedRemoteAuths -= len(txn.Txn.GetAuthorizations())
		}
	}
	p.unprocessedRemoteTxns.Txns = slices.Delete(p.unprocessedRemoteTxns.Txns, 0, n)
	p.unprocessedRemoteTxns.Senders = slices.Delete(p.unprocessedRemoteTxns.Senders, 0, n*length.Addr)
	p.unprocessedRemoteTxns.IsLocal = slices.Delete(p.unprocessedRemoteTxns.IsLocal, 0, n)
	p.unprocessedRemotePeers = slices.Delete(p.unprocessedRemotePeers, 0, n)
	p.hasUnprocessedRemoteTxns.Store(len(p.unprocessedRemoteTxns.Txns) > 0)
}

// kickKZGOffenders requests at most one kick per peer in this batch. Several
// proofs can fail before admission determines which failures count.
// The caller holds p.lock, so send the requests asynchronously to avoid
// waiting for sentry I/O under the lock.
func (p *TxPool) kickKZGOffenders(ctx context.Context, txns []txnAdmission) {
	var offenders map[[64]byte]remoteSource
	for i := range txns {
		src := txns[i].source
		if txns[i].reason != txpoolcfg.UnmatchedBlobTxExt || src.peerID == nil || src.sentry == nil {
			continue
		}
		if offenders == nil {
			offenders = make(map[[64]byte]remoteSource)
		}
		offenders[src.peerKey()] = src
	}
	if len(offenders) == 0 {
		return
	}
	go func() {
		for _, src := range offenders {
			p.logger.Debug("[txpool] penalizing peer for KZG-fail blob txn", "peer", src.peerID)
			if _, err := src.sentry.PenalizePeer(ctx, &sentryproto.PenalizePeerRequest{
				PeerId:  src.peerID,
				Penalty: sentryproto.PenaltyKind_Kick,
			}); err != nil {
				p.logger.Debug("[txpool] PenalizePeer failed", "err", err)
			}
		}
	}()
}

// GetRlp returns the wire encoding for hash, or nil if it is unavailable.
// Callers can keep or modify the returned bytes after tx ends.
func (p *TxPool) GetRlp(tx kv.Tx, hash []byte) ([]byte, error) {
	var slot *TxnSlot
	var raw []byte
	p.lock.Lock()
	if mt := p.byHash[string(hash)]; mt != nil {
		slot = mt.TxnSlot
		raw = slot.Rlp
	}
	p.lock.Unlock()
	return readTxnRlp(tx, hash, slot, raw)
}

// readTxnRlp returns caller-owned wire bytes. Capture raw with slot under the pool lock
// because a flush can clear slot.Rlp as soon as the caller unlocks. The captured bytes
// stay valid for copying, and the database read and encoding can run outside the lock.
func readTxnRlp(tx kv.Tx, hash []byte, slot *TxnSlot, raw []byte) ([]byte, error) {
	if raw != nil {
		return bytes.Clone(raw), nil
	}
	// The snapshot may contain the row before the pool has restored the slot.
	row, err := tx.GetOne(kv.PoolTransaction, hash)
	if err != nil {
		return nil, err
	}
	if row != nil {
		return bytes.Clone(row[length.Addr:]), nil
	}
	// The caller's snapshot may predate the flush. The parsed body can reproduce
	// the full wire encoding only for transactions without blob sidecars.
	if slot == nil || slot.HasBlobs() {
		return nil, nil
	}
	var buf bytes.Buffer
	if err := slot.Txn.MarshalBinary(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// announcementsForNewPeers returns the hashes of admitted pending txns, then base-fee txns, each best first, so pool junk
// is offered last. A non-zero cfg.NewPeerAnnouncementsLimit caps their number. Queued and not yet validated txns are
// skipped. A peer that connects after a txn was announced, and is not sent its hash here, may not get it from this node
// at all. It returns false while the state view is stale, because a failed block update can leave the sub-pools out of
// order.
func (p *TxPool) announcementsForNewPeers() (types []byte, sizes []uint32, hashes []byte, ok bool) {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.announcementsForNewPeersLocked()
}

func (p *TxPool) announcementsForNewPeersLocked() (types []byte, sizes []uint32, hashes []byte, ok bool) {
	if p.stateViewStale {
		return nil, nil, nil, false
	}
	pending, baseFee := p.pending.best, p.baseFee.best
	slots := len(pending.ms) + len(baseFee.ms)
	if limit := p.cfg.NewPeerAnnouncementsLimit; limit != 0 {
		slots = int(min(uint64(slots), limit))
	}
	bestPending := bestOfSlice(pending.ms, pending.pendingBaseFee, min(slots, len(pending.ms)))
	bestBaseFee := bestOfHeap(baseFee.ms, baseFee.pendingBaseFee, slots-len(bestPending))
	n := len(bestPending) + len(bestBaseFee)
	types, sizes, hashes = make([]byte, 0, n), make([]uint32, 0, n), make([]byte, 0, n*len(common.Hash{}))
	for _, txns := range [][]*metaTxn{bestPending, bestBaseFee} {
		for _, txn := range txns {
			types = append(types, txn.TxnSlot.TxType())
			sizes = append(sizes, txn.TxnSlot.Size)
			hashes = append(hashes, txn.TxnSlot.IDHash[:]...)
		}
	}
	return types, sizes, hashes, true
}

func compareBest(pendingBaseFee uint256.Int) func(a, b *metaTxn) int {
	return func(a, b *metaTxn) int {
		switch {
		case a.better(b, pendingBaseFee):
			return -1
		case b.better(a, pendingBaseFee):
			return 1
		}
		return 0
	}
}

// bestOfSlice returns the n best txns, best first, without reordering txns. The pending best slice is
// usually sorted already, so a copy is sorted only when it is not.
func bestOfSlice(txns []*metaTxn, pendingBaseFee uint256.Int, n int) []*metaTxn {
	if n == 0 {
		return nil
	}
	cmp := compareBest(pendingBaseFee)
	if !slices.IsSortedFunc(txns, cmp) {
		txns = slices.Clone(txns)
		slices.SortFunc(txns, cmp)
	}
	return txns[:n:n]
}

// bestOfHeap returns the n best txns of a best queue's heap, best first, without changing the heap. It pops
// from a frontier that starts at the root and gains the children of each popped txn, so it costs O(n log n)
// whatever the heap size. Sorting a copy is cheaper when all txns are wanted.
func bestOfHeap(txns []*metaTxn, pendingBaseFee uint256.Int, n int) []*metaTxn {
	if n == 0 || n == len(txns) {
		return bestOfSlice(txns, pendingBaseFee, n)
	}
	best := make([]*metaTxn, 0, n)
	frontier := &heapFrontier{ms: make([]*metaTxn, 1, n+1), pendingBaseFee: pendingBaseFee}
	frontier.ms[0] = txns[0]
	for len(best) < n {
		mt := heap.Pop(frontier).(*metaTxn)
		best = append(best, mt)
		for child := 2*mt.bestIndex + 1; child <= 2*mt.bestIndex+2 && child < len(txns); child++ {
			heap.Push(frontier, txns[child])
		}
	}
	return best
}

// heapFrontier is a best-first heap that, unlike BestQueue, leaves metaTxn.bestIndex unchanged.
type heapFrontier struct {
	ms             []*metaTxn
	pendingBaseFee uint256.Int
}

func (f *heapFrontier) Len() int           { return len(f.ms) }
func (f *heapFrontier) Less(i, j int) bool { return f.ms[i].better(f.ms[j], f.pendingBaseFee) }
func (f *heapFrontier) Swap(i, j int)      { f.ms[i], f.ms[j] = f.ms[j], f.ms[i] }
func (f *heapFrontier) Push(x any)         { f.ms = append(f.ms, x.(*metaTxn)) }
func (f *heapFrontier) Pop() any {
	last := f.ms[len(f.ms)-1]
	f.ms = f.ms[:len(f.ms)-1]
	return last
}

func (p *TxPool) idHashKnown(tx kv.Tx, hash []byte, hashS string) (bool, error) {
	if _, ok := p.remoteFrames.pending[hashS]; ok {
		return true, nil
	}
	if _, ok := p.unprocessedRemoteByHash[hashS]; ok {
		return true, nil
	}
	if _, ok := p.byHash[hashS]; ok {
		return true, nil
	}
	if _, ok := p.minedBlobTxnsByHash[hashS]; ok {
		return true, nil
	}
	if rejection, ok := p.frameRejections.Get(hashS); ok {
		// Expired rejections permit a retry even if the discarded transaction's
		// persisted pool row has not been removed yet.
		return rejection.applies(p, p.stateGeneration), nil
	}
	if reason, ok := p.discardReasonsLRU.Get(hashS); ok {
		return !refetchableDiscard(reason), nil
	}
	return tx.Has(kv.PoolTransaction, hash)
}

func (p *TxPool) IdHashKnown(tx kv.Tx, hash []byte) (bool, error) {
	hashS := string(hash)
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.idHashKnown(tx, hash, hashS)
}

// KnownTxnReason returns AlreadyKnown only for transactions currently in the pool.
// Otherwise it returns a cached rejection that still applies,
// or NotSet if admission is needed.
func (p *TxPool) KnownTxnReason(hash []byte) txpoolcfg.DiscardReason {
	p.lock.Lock()
	defer p.lock.Unlock()
	hashS := string(hash)
	if _, ok := p.byHash[hashS]; ok {
		return txpoolcfg.AlreadyKnown
	}
	if reason, ok := p.discardReasonsLRU.Get(hashS); ok && reason == txpoolcfg.InvalidAuthorizationNonce {
		return reason
	}
	// Sender-policy rejections still need admission's current account-nonce check.
	if rejection, ok := p.frameRejections.Get(hashS); ok && rejection.blocker == (common.Hash{}) && rejection.applies(p, p.stateGeneration) {
		return rejection.reason
	}
	return txpoolcfg.NotSet
}

func (p *TxPool) FilterKnownIdHashes(tx kv.Tx, hashes Hashes) (unknownHashes Hashes, err error) {
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := 0; i < len(hashes); i += 32 {
		known, err := p.idHashKnown(tx, hashes[i:i+32], string(hashes[i:i+32]))
		if err != nil {
			return unknownHashes, err
		}
		if !known {
			unknownHashes = append(unknownHashes, hashes[i:i+32]...)
		}
	}
	return unknownHashes, err
}

// refetchableDiscard allows another fetch of the same hash even before its pool row
// is removed. Chain or pool state can change after a discard. A peer can also
// supply a corrected blob sidecar because the transaction hash does not cover it.
func refetchableDiscard(reason txpoolcfg.DiscardReason) bool {
	switch reason {
	case txpoolcfg.InvalidSender, txpoolcfg.NonceTooDistant, txpoolcfg.BlobNonceGap,
		txpoolcfg.FrameValidationUnavailable, txpoolcfg.FrameStateChanged,
		txpoolcfg.UnequalBlobTxExt, txpoolcfg.BlobHashCheckFail, txpoolcfg.UnmatchedBlobTxExt:
		return true
	}
	return false
}

// HeldOrQueuedIdHashes splits hashes into the ones the pool holds and the ones queued for its validation.
// A discarded txn that a refetch would drop as known counts as held; one a refetch can fix is neither.
func (p *TxPool) HeldOrQueuedIdHashes(tx kv.Tx, hashes Hashes) (held, queued Hashes, err error) {
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := 0; i < len(hashes); i += 32 {
		hash, hashS := hashes[i:i+32], string(hashes[i:i+32])
		_, inQueue := p.unprocessedRemoteByHash[hashS]
		_, simulating := p.remoteFrames.pending[hashS] // a frame leaves the queue before its simulation ends
		if inQueue || simulating {
			queued = append(queued, hash...)
			continue
		}
		known, err := p.idHashKnown(tx, hash, hashS)
		if err != nil {
			return held, queued, err
		}
		if known {
			held = append(held, hash...)
		}
	}
	return held, queued, nil
}

func (p *TxPool) PooledSenders(hashes Hashes) []accounts.Address {
	senders := make([]accounts.Address, hashes.Len())
	p.lock.Lock()
	defer p.lock.Unlock()
	for i := range senders {
		mt, ok := p.byHash[string(hashes.At(i))]
		if !ok {
			continue
		}
		if addr, ok := p.senders.senderID2Addr[mt.TxnSlot.SenderID]; ok {
			senders[i] = accounts.InternAddress(addr)
		}
	}
	return senders
}

func (p *TxPool) getCachedBlobTxnLocked(tx kv.Tx, hash []byte) (*metaTxn, error) {
	if mt, ok := p.minedBlobTxnsByHash[string(hash)]; ok && len(mt.TxnSlot.BlobBundles) != 0 {
		return mt, nil
	}
	if txn, ok := p.unprocessedRemoteByHash[string(hash)]; ok {
		return newMetaTxn(txn, false, 0), nil
	}
	if mt, ok := p.byHash[string(hash)]; ok {
		return mt, nil
	}
	v, err := tx.GetOne(kv.PoolTransaction, hash)
	if err != nil {
		return nil, fmt.Errorf("TxPool.getCachedBlobTxnLocked: Get: %d, %w", len(hash), err)
	}
	if len(v) == 0 {
		return nil, nil
	}
	if len(v) < 20 {
		p.logger.Warn("[txpool] getCachedBlobTxnLocked: truncated row", "hash", hex.EncodeToString(hash), "len", len(v))
		return nil, nil
	}
	txnRlp := bytes.Clone(v[20:])
	parseCtx := NewTxnParseContext(p.chainID)
	parseCtx.WithSender(false)
	txnSlot := &TxnSlot{}
	if _, err := parseCtx.ParseTransaction(txnRlp, 0, txnSlot, nil, false, true, nil); err != nil {
		p.logger.Warn("[txpool] getCachedBlobTxnLocked: parseTransaction", "hash", hex.EncodeToString(hash), "err", err)
		return nil, nil
	}
	return newMetaTxn(txnSlot, false, 0), nil
}

func (p *TxPool) IsLocal(idHash []byte) bool {
	hashS := string(idHash)
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.isLocalLRU.Contains(hashS)
}

func (p *TxPool) AddNewGoodPeer(sentry sentryproto.SentryClient, peerID PeerID) {
	if p.cfg.NoGossip {
		return
	}
	p.recentlyConnectedPeers.AddPeer(sentry, peerID)
}

func (p *TxPool) PeerDisconnected(sentry sentryproto.SentryClient, peerID PeerID) {
	p.recentlyConnectedPeers.RemovePeer(sentry, peerID)
}

func (p *TxPool) Started() bool {
	return p.started.Load()
}

func (p *TxPool) waitForBlock(ctx context.Context, n int, onTopOf uint64, stop <-chan struct{}) bool {
	last := p.lastSeenBlock.Load()
	if last >= onTopOf {
		return true
	}
	p.logger.Trace("[txpool] Waiting for block", "expecting", onTopOf, "lastSeen", last, "txRequested", n)
	return p.waitForCondition(ctx, stop, func() bool {
		return p.lastSeenBlock.Load() >= onTopOf
	})
}

// best fills txns with up to n pending transactions in priority order. The batch fits the
// blob gas and RLP byte budgets. Its execution gas limits can add up to more than the budget
// because selection deducts only intrinsic gas, including any applicable gas floor.
//
// A true result means selection ran, even if the count is zero. With no error, false means
// the parent wait stopped or the pool's state view was stale.
func (p *TxPool) best(ctx context.Context, n int, txns *TxnsRlp, onTopOf uint64,
	parentBlockWaitStop <-chan struct{},
	availableGas mdgas.FullMdGas,
	yielded mapset.Set[[32]byte], availableRlpSpace int,
) (bool, int, error) {
	for {
		if !p.waitForBlock(ctx, n, onTopOf, parentBlockWaitStop) {
			p.logger.Debug("[txpool] Parent block wait stopped", "expecting", onTopOf, "lastSeen", p.lastSeenBlock.Load())
			return false, 0, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return false, 0, err
		}
		// An unwind can lower the head after the wait returns. Recheck the height under
		// the lock and keep it through selection so nothing is marked as yielded below
		// the requested parent height.
		p.lock.Lock()
		if p.lastSeenBlock.Load() >= onTopOf {
			break
		}
		p.lock.Unlock()
	}
	defer p.lock.Unlock()
	if p.stateViewStale {
		return false, 0, nil
	}
	return true, p.selectBestLocked(n, txns, onTopOf, availableGas, yielded, availableRlpSpace, nil), nil
}

// selectBestLocked selects from memory while the caller holds the pool lock.
// A snapshot opened before locking can miss rows written by a concurrent flush.
// Waiting for a reader slot under the lock can deadlock with readers waiting for that same lock.
func (p *TxPool) selectBestLocked(n int, txns *TxnsRlp, onTopOf uint64,
	availableGas mdgas.FullMdGas, yielded mapset.Set[[32]byte], availableRlpSpace int, warmupCtx context.Context,
) int {
	best := p.pending.best

	isEIP3860 := p.isShanghai()
	isEIP7623 := p.isPrague()
	isAmsterdam := p.isAmsterdam()
	minTxGas := mdgas.MinTxGas(isAmsterdam)

	if warmupCtx == nil {
		txns.Resize(uint(min(n, len(best.ms))))
	}
	var toDiscard, toDemote []*metaTxn
	pendingBaseFee, pendingBlobFee := p.pendingBaseFee.Load(), p.pendingBlobFee.Load()
	count := 0
	i := 0

	for ; count < n && i < len(best.ms); i++ {
		if warmupCtx != nil && warmupCtx.Err() != nil {
			break
		}
		// if we wouldn't have enough gas for a standard transaction then quit out early
		if availableGas.Execution < minTxGas {
			break
		}
		if availableRlpSpace <= 0 {
			break
		}

		mt := best.ms[i]
		slot := mt.TxnSlot

		if yielded != nil && yielded.Contains(slot.IDHash) {
			continue
		}
		var limits mdgas.MdGas
		var intrinsicGasResult mdgas.IntrinsicGasCalcResult
		var err error
		frame, isFrame := slot.Txn.(*types.FrameTransaction)
		if isFrame {
			intrinsicGasResult.ExecutionGas, intrinsicGasResult.FloorGasCost, limits, err = frame.GasLimits()
		} else {
			limits, err = protocol.TransactionGasLimits(slot.Txn, isAmsterdam)
		}
		if err != nil {
			continue
		}
		// A pending blob transaction can become underpriced before it reaches the
		// bottom of the pool, where promotion would normally demote it.
		if !coversPendingFees(mt, limits.Total(), pendingBaseFee, pendingBlobFee) {
			if warmupCtx == nil {
				toDemote = append(toDemote, mt)
			}
			continue
		}
		if !isFrame && slot.GetGas() > p.blockGasLimit.Load() {
			continue
		}
		executionGas, stateGas := limits.Execution, limits.State
		if executionGas > availableGas.Execution {
			continue
		}
		if stateGas > availableGas.State {
			continue
		}

		wireSize := int(slot.Size)
		if wireSize == 0 {
			p.logger.Error("[txpool] pending transaction has no encoded size", "hash", common.Hash(slot.IDHash))
			continue
		}
		if wireSize > availableRlpSpace {
			p.logger.Debug("[txpool] skipping txn bigger than available rlp space", "size", wireSize, "available", availableRlpSpace)
			continue
		}

		parsed := slot.Txn
		if slot.HasBlobs() {
			// The parsed body omits the sidecar. Keep a transaction with a missing wrapper
			// pending until it is available, and return the full wrapper when selecting it.
			if len(slot.Rlp) == 0 {
				continue
			}
			if warmupCtx == nil {
				parsed = nil
			}
		}

		// Skip transactions that require more blob gas than is available
		blobCount := uint64(len(slot.GetBlobHashes()))
		if blobCount > 0 {
			if p.isOsaka() {
				proofs := slot.Proofs()
				if len(proofs) != int(blobCount)*int(params.CellsPerExtBlob) { // cell_proofs contains exactly CELLS_PER_EXT_BLOB * len(blobs) cell proofs
					if warmupCtx == nil {
						toDiscard = append(toDiscard, mt)
					}
					continue
				}
			}
			if blobCount*params.GasPerBlob > availableGas.Blob {
				continue
			}
		}

		sender := p.senders.senderID2Addr[slot.SenderID]
		// The gas limits determine whether a transaction fits. Until it executes,
		// estimate the execution gas left for later candidates by deducting its
		// intrinsic cost. From Prague onward, use the gas floor if it is higher.
		// Warmup deducts at least the declared gas limit.
		if !isFrame {
			to := slot.Txn.GetTo()
			isSelfTransfer := to != nil && *to == sender
			intrinsicGasResult, _ = poolIntrinsicGas(slot.Txn, isSelfTransfer, isEIP3860, isEIP7623, isAmsterdam)
		}
		intrinsicGas := intrinsicGasResult.ExecutionGas
		if isEIP7623 {
			intrinsicGas = intrinsicGasResult.RequiredGas()
		}
		chargedGas := intrinsicGas
		if warmupCtx != nil {
			if isFrame {
				chargedGas = max(chargedGas, limits.Total())
			} else {
				chargedGas = max(chargedGas, slot.GetGas())
			}
		}
		if chargedGas > availableGas.Execution {
			// we might find another txn with a low enough intrinsic gas to include so carry on
			continue
		}
		availableGas.Execution -= chargedGas
		availableGas.Blob -= blobCount * params.GasPerBlob
		availableRlpSpace -= wireSize
		if warmupCtx != nil {
			txns.Resize(uint(count + 1))
		}
		txns.Txns[count] = slot.Rlp
		txns.ParsedTxn[count] = parsed
		copy(txns.Senders.At(count), sender[:])
		txns.IsLocal[count] = mt.subPool&IsLocal != 0
		if yielded != nil && warmupCtx == nil {
			yielded.Add(slot.IDHash)
		}
		count++
	}

	txns.Resize(uint(count))
	for _, mt := range toDemote {
		p.pending.Remove(mt, "best", p.logger)
		p.baseFee.Add(mt, "demote-best", p.logger)
	}
	for _, mt := range toDiscard {
		p.pending.Remove(mt, "best", p.logger)
		p.discardLocked(mt, txpoolcfg.UnmatchedBlobTxExt)
	}
	if len(toDemote)+len(toDiscard) > 0 {
		p.pending.EnforceBestInvariants() // Remove swaps the last txn into the removed one's place
	}

	if warmupCtx == nil {
		p.logger.Debug("[txpool] Processing best request", "last", onTopOf, "txRequested", n, "txAvailable", len(best.ms), "txProcessed", i, "txReturned", count)
	}
	return count
}

func (p *TxPool) ProvideTxns(ctx context.Context, opts ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	if !p.Started() {
		return nil, ctx.Err()
	}

	provideOptions := txnprovider.ApplyProvideOptions(opts...)
	var txnsRlp TxnsRlp
	_, _, err := p.best(
		ctx,
		provideOptions.Amount,
		&txnsRlp,
		provideOptions.ParentBlockNum,
		provideOptions.ParentBlockWaitStop,
		provideOptions.GasTarget,
		provideOptions.TxnIdsFilter,
		provideOptions.AvailableRlpSpace,
	)
	if err != nil {
		return nil, err
	}

	txns := make([]types.Transaction, 0, len(txnsRlp.ParsedTxn))
	for i, txn := range txnsRlp.ParsedTxn {
		if txn == nil {
			// Type-3 and frame transactions with blobs carry their sidecars in the network wrapper.
			var err error
			txn, err = types.DecodeWrappedTransaction(txnsRlp.Txns[i])
			if err != nil {
				return nil, err
			}
		}

		txn.SetSender(accounts.InternAddress(txnsRlp.Senders.AddressAt(i)))
		txns = append(txns, txn)
	}

	return txns, nil
}

// PeekBest fills txns with the selected wire encodings when it returns true and no error.
// The bytes stay valid after return. Treat them as read-only because some share storage with the pool.
func (p *TxPool) PeekBest(ctx context.Context, n int, txns *TxnsRlp, onTopOf uint64) (bool, error) {
	onTime, _, err := p.best(ctx, n, txns, onTopOf, nil,
		mdgas.NewFullMdGas(math.MaxUint64, math.MaxUint64, math.MaxUint64), nil, math.MaxInt)
	if err != nil || !onTime {
		return onTime, err
	}
	// A flush releases the encoding of an ordinary transaction. Only callers requesting
	// wire bytes need to encode it again, and they can do that outside the pool lock.
	var buf bytes.Buffer
	for i, raw := range txns.Txns {
		if len(raw) == 0 {
			buf.Reset()
			if err := txns.ParsedTxn[i].MarshalBinary(&buf); err != nil {
				return false, err
			}
			txns.Txns[i] = bytes.Clone(buf.Bytes())
		}
	}
	return true, nil
}

func (p *TxPool) WarmupTxns(ctx context.Context, head common.Hash, height, gasBudget uint64, limit int, seen mapset.Set[[32]byte]) (types.Transactions, error) {
	n := min(limit, int(min(gasBudget/mdgas.MinTxGas(true), math.MaxInt)))
	if n <= 0 || !p.Started() || ctx.Err() != nil || !p.lock.TryLock() {
		return nil, ctx.Err()
	}
	if p.stateViewStale || p.lastSeenBlock.Load() != height || p.stateBlockHash != head {
		p.lock.Unlock()
		return nil, nil
	}
	var selected TxnsRlp
	p.selectBestLocked(n, &selected, height, mdgas.NewFullMdGas(gasBudget, gasBudget, math.MaxUint64), seen, math.MaxInt, ctx)
	p.lock.Unlock()

	var buf bytes.Buffer
	for i, txn := range selected.ParsedTxn {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		privateTxn, err := warmupCopy(txn, selected.Txns[i], &buf)
		if err != nil {
			return nil, err
		}
		privateTxn.SetSender(accounts.InternAddress(selected.Senders.AddressAt(i)))
		selected.ParsedTxn[i] = privateTxn
	}
	return selected.ParsedTxn, nil
}

func warmupCopy(txn types.Transaction, raw []byte, buf *bytes.Buffer) (types.Transaction, error) {
	if len(raw) == 0 || len(txn.GetBlobHashes()) != 0 {
		buf.Reset()
		if err := txn.MarshalBinary(buf); err != nil {
			return nil, err
		}
		raw = buf.Bytes()
	}
	return types.DecodeTransaction(raw)
}

func (p *TxPool) CountContent() (int, int, int) {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.countContent()
}

func (p *TxPool) countContent() (int, int, int) {
	pending, baseFee := p.pending.Len(), p.baseFee.Len()
	// Every indexed transaction outside pending and base-fee is queued or parked.
	// RPC reports both as queued.
	queued := len(p.byHash) - pending - baseFee
	return pending, baseFee, queued
}

func (p *TxPool) AddRemoteTxns(_ context.Context, newTxns TxnSlots, peerID PeerID, sentry sentryproto.SentryClient) {
	if p.cfg.NoGossip {
		// if no gossip, then
		// disable adding remote transactions
		// consume remote txn from fetch
		return
	}

	defer addRemoteTxnsTimer.ObserveDuration(time.Now())
	p.lock.Lock()
	defer p.lock.Unlock()
	src := remoteSource{peerID: peerID, sentry: sentry}
	now := time.Now()
	for i, txn := range newTxns.Txns {
		if len(p.unprocessedRemoteTxns.Txns) >= remoteTxnQueueLimit {
			break
		}
		hashS := string(txn.IDHash[:])
		if _, ok := p.remoteFrames.pending[hashS]; ok {
			continue
		}
		_, ok := p.unprocessedRemoteByHash[hashS]
		if ok {
			continue
		}
		txn.ensureSize()
		if uint64(txn.Size) > remoteTxnQueueByteLimit-p.unprocessedRemoteBytes {
			continue
		}
		authorizations := len(txn.Txn.GetAuthorizations())
		if authorizations > maxRemoteAuthorizations-p.unprocessedRemoteAuths {
			continue
		}
		if txn.TxType() == FrameTxnType && !p.remoteFrames.reserve(txn, src, now) {
			continue
		}
		if len(txn.BlobBundles) == 0 {
			// Queued slices must not retain network packets outside the byte budget.
			// Blob bundles already own their payload.
			txn.Rlp = bytes.Clone(txn.Rlp)
		}
		p.unprocessedRemoteByHash[hashS] = txn
		p.unprocessedRemoteBytes += uint64(txn.Size)
		p.unprocessedRemoteAuths += authorizations
		p.unprocessedRemoteTxns.Append(txn, newTxns.Senders.At(i), false)
		p.unprocessedRemotePeers = append(p.unprocessedRemotePeers, src)
	}
	p.hasUnprocessedRemoteTxns.Store(len(p.unprocessedRemoteTxns.Txns) > 0)
}

func toBlobs(_blobs [][]byte) []*goethkzg.Blob {
	blobs := make([]*goethkzg.Blob, len(_blobs))
	for i, _blob := range _blobs {
		blobs[i] = (*goethkzg.Blob)(_blob)
	}
	return blobs
}

// poolIntrinsicGas takes isSelfTransfer from the caller because the pool may know
// the sender even when the transaction's sender cache is empty. Only a known
// match between sender and recipient qualifies for the lower EIP-2780 cost.
func poolIntrinsicGas(txn types.Transaction, isSelfTransfer, isShanghai, isPrague, isAmsterdam bool) (mdgas.IntrinsicGasCalcResult, bool) {
	accessList := txn.GetAccessList()
	return mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data: txn.GetData(),
		// Use the on-tx authorization list length, not len(AuthAndNonces): per
		// EIP-7702 the sender pays for every auth tuple regardless of validity,
		// and AuthAndNonces only holds successfully-recovered entries.
		AuthorizationsLen:  uint64(len(txn.GetAuthorizations())),
		AccessListLen:      uint64(len(accessList)),
		StorageKeysLen:     uint64(accessList.StorageKeys()),
		IsContractCreation: txn.IsContractDeploy(),
		IsSelfTransfer:     isSelfTransfer,
		HasValue:           !txn.GetValue().IsZero(),
		IsEIP2:             true,
		IsEIP2028:          true,
		IsEIP3860:          isShanghai,
		IsEIP7623:          isPrague,
		IsEIP7976:          isAmsterdam,
		IsEIP7981:          isAmsterdam,
		IsEIP2780:          isAmsterdam,
	})
}

func (p *TxPool) validateOrdinaryTxn(a *txnAdmission, view *admissionView, unwinding bool) (txpoolcfg.DiscardReason, error) {
	txn, isLocal := a.txn, a.local
	a.checkedAccountSlots = false
	isEIP3860 := p.isShanghai()
	isPrague := p.isPrague()
	isAmsterdam := p.isAmsterdam()
	isEIP7954 := isAmsterdam
	if txn.IsCreation() {
		if err := vm.CheckMaxInitCodeSize(uint64(txn.GetDataLen()), isEIP3860, isEIP7954); err != nil {
			return txpoolcfg.InitCodeTooLarge, nil
		}
	}

	if txn.TxType() == SetCodeTxnType {
		if err := types.ValidateSetCodePrerequisites(txn.Txn.GetAuthorizations(), txn.IsCreation(), isPrague); err != nil {
			//nolint:errorlint // ValidateSetCodePrerequisites returns these errors directly.
			switch err {
			case types.ErrSetCodePrePrague:
				return txpoolcfg.TypeNotActivated, nil
			case types.ErrSetCodeContractCreation:
				return txpoolcfg.InvalidCreateTxn, nil
			case types.ErrSetCodeEmptyAuthorizations:
				return txpoolcfg.NoAuthorizations, nil
			}
			return txpoolcfg.NotSet, err
		}
	}

	// A no-op for legacy and access-list transactions: GetFeeCap and GetTipCap both return the gas price there
	if txn.GetFeeCap().Lt(txn.GetTipCap()) {
		return txpoolcfg.TipAboveFeeCap, nil
	}

	// Drop non-local transactions under our own minimal accepted gas price or tip
	if !isLocal && uint256.NewInt(p.cfg.MinFeeCap).Cmp(txn.GetFeeCap()) == 1 {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx underpriced idHash=%x local=%t, feeCap=%d, cfg.MinFeeCap=%d", txn.IDHash, isLocal, txn.GetFeeCap(), p.cfg.MinFeeCap))
		}
		return txpoolcfg.UnderPriced, nil
	}

	txnSender, senderOk := txn.Txn.GetSender()
	to := txn.Txn.GetTo()
	isSelfTransfer := senderOk && to != nil && txnSender.Value() == *to
	intrinsic, overflow := poolIntrinsicGas(txn.Txn, isSelfTransfer, isEIP3860, isPrague, isAmsterdam)
	gasLimit := txn.GetGas()

	if txn.Traced {
		p.logger.Info(fmt.Sprintf("TX TRACING: validateTx intrinsic gas idHash=%x gas=%d", txn.IDHash, intrinsic.RequiredGas()))
	}
	if overflow {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx intrinsic gas calculated failed due to overflow idHash=%x", txn.IDHash))
		}
		return txpoolcfg.GasUintOverflow, nil
	}
	if intrinsic.ExceedsGasLimit(gasLimit) {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx intrinsic gas > txn.gas idHash=%x gas=%d, txn.gas=%d", txn.IDHash, intrinsic.RequiredGas(), gasLimit))
		}
		return txpoolcfg.IntrinsicGas, nil
	}
	if blockGasLimit := p.blockGasLimit.Load(); gasLimit > blockGasLimit {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx txn.gas > block gas limit idHash=%x gas=%d, block gas limit=%d", txn.IDHash, gasLimit, blockGasLimit))
		}
		return txpoolcfg.GasLimitTooHigh, nil
	}
	// The pool applies the declared gas cap even before Osaka.
	if mdgas.ExceedsDeclaredGasCap(gasLimit, isAmsterdam) || intrinsic.ExceedsExecutionGasCap(isAmsterdam) {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx gas cap exceeded idHash=%x gas=%d intrinsicGas=%d", txn.IDHash, gasLimit, intrinsic.RequiredGas()))
		}
		return txpoolcfg.GasLimitTooHigh, nil
	}

	// An unwind can return a transaction when the sender is already above its
	// per-account slot limit. Rejecting it as spam can evict some higher-nonce
	// transactions and leave others queued behind the missing nonce.
	a.checkedAccountSlots = !unwinding && !isLocal
	if a.checkedAccountSlots && p.exceedsAccountSlots(txn, view) {
		return txpoolcfg.Spammer, nil
	}

	// Check nonce and balance
	senderNonce, senderBalance, senderCodeHash, err := p.senders.info(view.state, txn.SenderID)
	if err != nil {
		return txpoolcfg.ErrGetSenderInfo, fmt.Errorf("validateTx: sender info for idHash=%x senderID=%d: %w", txn.IDHash, txn.SenderID, err)
	}
	if senderNonce > txn.Nonce {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx nonce too low idHash=%x nonce in state=%d, txn.nonce=%d", txn.IDHash, senderNonce, txn.Nonce))
		}
		return txpoolcfg.NonceTooLow, nil
	}

	// Transactor should have enough funds to cover the costs
	total := requiredBalance(txn)
	if senderBalance.Cmp(total) < 0 {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx insufficient funds idHash=%x balance in state=%d, txn.gas*txn.tip=%d", txn.IDHash, senderBalance, total))
		}
		return txpoolcfg.InsufficientFunds, nil
	}
	if !senderCodeHash.IsEmpty() {
		blocksECDSATxns, err := p.senderCodeBlocksECDSATxns(view.state, txn.SenderID, senderCodeHash)
		if err != nil {
			return txpoolcfg.ErrGetSenderInfo, err
		}
		if blocksECDSATxns {
			return txpoolcfg.InvalidSender, nil
		}
		all, _ := view.indexes(p)
		penalty := view.bySender[txn.SenderID]
		if !penalty.retains(all.get(txn.SenderID, txn.Nonce)) {
			if all.count(txn.SenderID) > penalty.count {
				return txpoolcfg.DelegatedTxnLimit, nil
			}
			if txn.Nonce != senderNonce {
				return txpoolcfg.DelegatedNonceGap, nil
			}
		}
	}
	if txn.HasBlobs() {
		return p.validateBlobTxn(txn, isLocal, view), nil
	}
	return txpoolcfg.Success, nil
}

func (p *TxPool) exceedsAccountSlots(txn *TxnSlot, view *admissionView) bool {
	all, byHash := view.indexes(p)
	penalty := view.bySender[txn.SenderID]
	slots := all.count(txn.SenderID) - penalty.count
	if uint64(slots) <= p.cfg.AccountSlots || penalty.retains(byHash[string(txn.IDHash[:])]) {
		return false
	}
	if txn.Traced {
		p.logger.Info(fmt.Sprintf("TX TRACING: validateTx marked as spamming idHash=%x slots=%d, limit=%d", txn.IDHash, slots, p.cfg.AccountSlots))
	}
	return true
}

// validateBlobTxn reads pooled transactions to check blob limits, so the caller must hold p.lock.
func (p *TxPool) validateBlobTxn(txn *TxnSlot, isLocal bool, view *admissionView) txpoolcfg.DiscardReason {
	if !p.isCancun() {
		return txpoolcfg.TypeNotActivated
	}
	if txn.IsCreation() {
		return txpoolcfg.InvalidCreateTxn
	}
	blobHashes := txn.GetBlobHashes()
	blobCount := len(blobHashes)
	if blobCount == 0 {
		return txpoolcfg.NoBlobs
	}
	if blobCount > min(params.MaxBlobsPerTxn, int(p.GetMaxBlobsPerBlock())) {
		return txpoolcfg.TooManyBlobs
	}

	return p.blobLimitReason(txn, isLocal, view)
}

func (p *TxPool) blobLimitReason(txn *TxnSlot, isLocal bool, view *admissionView) txpoolcfg.DiscardReason {
	all, byHash := view.indexes(p)
	penalty := view.bySender[txn.SenderID]
	added := all.addedBlobs(txn, penalty)
	blobs := all.blobCount(txn.SenderID) - penalty.blobs + added
	if !isLocal && blobs > p.cfg.BlobSlots && !penalty.retains(byHash[string(txn.IDHash[:])]) {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: sender blob limit exceeded idHash=%x blobs=%d, limit=%d", txn.IDHash, blobs, p.cfg.BlobSlots))
		}
		return txpoolcfg.BlobSlotsOverflow
	}
	total := p.totalBlobsInPool.Load()
	if view.original != nil {
		total = view.original.totalBlobs
	}
	total -= view.evictedBlobs
	if added > 0 && total >= p.cfg.TotalBlobPoolLimit {
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: total blobs limit reached in pool limit=%d current blobs=%d", p.cfg.TotalBlobPoolLimit, total))
		}
		return txpoolcfg.BlobPoolOverflow
	}

	return txpoolcfg.Success
}

// addedBlobs counts only the extra blobs in a replacement. If a sender penalty
// will remove the matching transaction first, all of the incoming blobs are new.
func (b *BySenderAndNonce) addedBlobs(txn *TxnSlot, penalty senderPenalty) uint64 {
	blobs := uint64(len(txn.GetBlobHashes()))
	if found := b.get(txn.SenderID, txn.Nonce); penalty.retains(found) {
		return blobs - min(blobs, uint64(len(found.TxnSlot.GetBlobHashes())))
	}
	return blobs
}

// validateBlobSidecar verifies the sidecar against the transaction using the active fork's
// proof rules. Fork checks use atomic flags, so verification can run without the pool lock.
// From Amsterdam onward, callers can collect the derived cells in cellsByHash.
func (p *TxPool) validateBlobSidecar(txn *TxnSlot, cellsByHash blobCells) txpoolcfg.DiscardReason {
	blobHashes := txn.GetBlobHashes()
	blobCount := len(blobHashes)
	if blobCount != len(txn.BlobBundles) {
		p.logger.Debug(fmt.Sprintf("TX POOL: blobCount %d != len(blobs) %d", blobCount, len(txn.BlobBundles)))
		return txpoolcfg.UnequalBlobTxExt
	}
	blobs := txn.Blobs()
	commitments := txn.Commitments()
	proofs := txn.Proofs()

	if len(blobs) != len(commitments) {
		p.logger.Debug(fmt.Sprintf("TX POOL: len(blobs) %d != len(commitments) %d", len(blobs), len(commitments)))
		return txpoolcfg.UnequalBlobTxExt
	}
	if p.isOsaka() {
		if len(proofs) != len(blobs)*int(params.CellsPerExtBlob) { // cell_proofs contains exactly CELLS_PER_EXT_BLOB * len(blobs) cell proofs
			return txpoolcfg.UnmatchedBlobTxExt
		}
	} else {
		if len(commitments) != len(proofs) {
			p.logger.Debug(fmt.Sprintf("TX POOL: NOT OSAKA len(commitments) %d != len(proofs) %d", len(commitments), len(proofs)))
			return txpoolcfg.UnequalBlobTxExt
		}
	}

	for i := range commitments {
		if libkzg.KZGToVersionedHash(commitments[i]) != libkzg.VersionedHash(blobHashes[i]) {
			return txpoolcfg.BlobHashCheckFail
		}
	}

	if p.isOsaka() {
		cells, err := libkzg.VerifyCellProofBatchWithCells(blobs, commitments, proofs)
		if err != nil {
			return txpoolcfg.UnmatchedBlobTxExt
		}
		if p.isAmsterdam() && cellsByHash != nil {
			for i, h := range blobHashes {
				cellsByHash.add(h, cells[i])
			}
		}
	} else {
		// https://github.com/ethereum/consensus-specs/blob/017a8495f7671f5fff2075a9bfc9238c1a0982f8/specs/deneb/polynomial-commitments.md#verify_blob_kzg_proof_batch
		kzgCtx := libkzg.Ctx()
		err := kzgCtx.VerifyBlobKZGProofBatch(toBlobs(blobs), commitments, proofs)
		if err != nil {
			return txpoolcfg.UnmatchedBlobTxExt
		}
	}

	return txpoolcfg.Success
}

// reusePooledSidecar looks up KZG-verified data by blob hash. Every blob,
// commitment and proof must match byte for byte. A sidecar can stay in the
// pool across a fork, so the proof count per blob must also match the active fork.
func (p *TxPool) reusePooledSidecar(txn *TxnSlot, cells blobCells) bool {
	hashes := txn.GetBlobHashes()
	if len(hashes) == 0 || len(hashes) != len(txn.BlobBundles) {
		return false
	}
	proofsPerBlob := 1
	if p.isOsaka() {
		proofsPerBlob = int(params.CellsPerExtBlob)
	}
	pooled := p.blobs.get(hashes)
	for i, incoming := range txn.BlobBundles {
		known := &pooled[i]
		if known.Blob == nil || len(incoming.Proofs) != proofsPerBlob {
			return false
		}
		if incoming.Commitment != known.Commitment || !slices.Equal(incoming.Proofs, known.Proofs) || !bytes.Equal(incoming.Blob, known.Blob) {
			return false
		}
	}
	if cells != nil && p.isAmsterdam() {
		// Collect cells only after the entire sidecar matches. GetBlobsV4 can
		// derive any cells missing from the bounded cache.
		for i, hash := range hashes {
			if pooled[i].Cells != nil {
				cells.add(hash, pooled[i].Cells)
			}
		}
	}
	return true
}

var maxUint256 = new(uint256.Int).SetAllOne()

// requiredBalance returns the sender funds needed for pool balance checks.
// Ordinary transactions need gasLimit*feeCap + blobGas*blobFeeCap + value.
// Frame transactions return zero: fees use separate payer validation and reservations,
// and value transfers are checked during execution.
func requiredBalance(txn *TxnSlot) *uint256.Int {
	if txn.TxType() == types.FrameTxType {
		return new(uint256.Int)
	}
	// See https://github.com/ethereum/EIPs/pull/3594
	total := uint256.NewInt(txn.GetGas())
	_, overflow := total.MulOverflow(total, txn.GetFeeCap())
	if overflow {
		return maxUint256
	}
	// and https://eips.ethereum.org/EIPS/eip-4844#gas-accounting
	blobCount := uint64(len(txn.GetBlobHashes()))
	if blobCount != 0 {
		maxBlobGasCost := uint256.NewInt(params.GasPerBlob)
		maxBlobGasCost.Mul(maxBlobGasCost, uint256.NewInt(blobCount))
		_, overflow = maxBlobGasCost.MulOverflow(maxBlobGasCost, txn.GetBlobFeeCap())
		if overflow {
			return maxUint256
		}
		_, overflow = total.AddOverflow(total, maxBlobGasCost)
		if overflow {
			return maxUint256
		}
	}

	_, overflow = total.AddOverflow(total, txn.GetValue())
	if overflow {
		return maxUint256
	}
	return total
}

func isTimeBasedForkActivated(isPostFlag *atomic.Bool, forkTime *uint64) bool {
	// once this flag has been set for the first time we no longer need to check the timestamp
	set := isPostFlag.Load()
	if set {
		return true
	}
	if forkTime == nil { // the fork is not enabled
		return false
	}

	// a zero here means the fork is always active
	if *forkTime == 0 {
		isPostFlag.Swap(true)
		return true
	}

	now := time.Now().Unix()
	activated := uint64(now) >= *forkTime
	if activated {
		isPostFlag.Swap(true)
	}
	return activated
}

func (p *TxPool) isShanghai() bool {
	return isTimeBasedForkActivated(&p.isPostShanghai, p.shanghaiTime)
}

func (p *TxPool) isCancun() bool {
	return isTimeBasedForkActivated(&p.isPostCancun, p.cancunTime)
}

func (p *TxPool) isPrague() bool {
	return isTimeBasedForkActivated(&p.isPostPrague, p.pragueTime)
}

func (p *TxPool) isOsaka() bool {
	return isTimeBasedForkActivated(&p.isPostOsaka, p.osakaTime)
}

func (p *TxPool) isAmsterdam() bool {
	return isTimeBasedForkActivated(&p.isPostAmsterdam, p.amsterdamTime)
}

func (p *TxPool) isBogota() bool {
	return isTimeBasedForkActivated(&p.isPostBogota, p.bogotaTime)
}

func (p *TxPool) GetMaxBlobsPerBlock() uint64 {
	now := time.Now().Unix()
	return p.chainConfig.GetMaxBlobsPerBlock(uint64(now))
}

const txnMaxSize = 128 * 1024

// ValidateSerializedTxn checks that the serialized transaction does not exceed the size limit for its type.
func ValidateSerializedTxn(serializedTxn []byte) error {
	// Blob transactions and wrapped frame transactions get extra room for sidecars.
	// A wrapped frame's inner transaction must still fit within txnMaxSize.
	const blobTxnMaxSize = 1024 * 1024
	if len(serializedTxn) <= txnMaxSize {
		return nil
	}
	dataPos, dataLen, legacy, err := rlp.Prefix(serializedTxn, 0)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrParseTxn, err)
	}
	txnType := LegacyTxnType
	if !legacy {
		if dataLen == 0 {
			return fmt.Errorf("%w: empty transaction", ErrParseTxn)
		}
		txnType = serializedTxn[dataPos]
		if dataPos > 0 {
			serializedTxn = serializedTxn[dataPos : dataPos+dataLen]
		}
	}
	maxSize := txnMaxSize
	if txnType == BlobTxnType {
		maxSize = blobTxnMaxSize
	} else if txnType == FrameTxnType {
		bodyPos, bodyLen, err := rlp.ParseList(serializedTxn, 1)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrParseTxn, err)
		}
		if bodyLen > 0 && serializedTxn[bodyPos] >= 0xc0 {
			innerPos, innerLen, err := rlp.ParseList(serializedTxn, bodyPos)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrParseTxn, err)
			}
			if 1+innerPos+innerLen-bodyPos <= txnMaxSize {
				maxSize = blobTxnMaxSize
			}
		}
	}
	if len(serializedTxn) > maxSize {
		return fmt.Errorf("%w: type=%d", ErrRlpTooBig, txnType)
	}
	return nil
}

func (p *TxPool) recoverAuthorizations(tx *TxnSlot) {
	if tx.TxType() != SetCodeTxnType || tx.AuthAndNonces != nil {
		return
	}
	auths := tx.Txn.GetAuthorizations()
	authorities := make([]AuthAndNonce, 0, len(auths))
	for i := range auths {
		auth := &auths[i]
		if !auth.ChainID.IsZero() && !auth.ChainID.Eq(&p.chainID) {
			continue
		}
		authority, err := auth.RecoverSigner()
		if err != nil {
			continue
		}
		authorities = append(authorities, AuthAndNonce{authority, auth.Nonce})
	}
	tx.AuthAndNonces = authorities
}

var (
	errStateViewStale         = errors.New("pool state recovery pending")
	errPoolNotReady           = errors.New("transaction pool is not ready; retry later")
	errPreparationRequired    = errors.New("transaction became eligible for preparation")
	errBlobProofFormatChanged = errors.New("blob proof format changed during admission")
)

func (p *TxPool) withLockedState(ctx context.Context, txns *TxnSlots, f func(kvcache.CacheView) error) error {
	for {
		p.lock.Lock()
		coreDB, cache, generation := p._chainDB, p._stateCache, p.stateGeneration
		stale := p.stateViewStale
		p.lock.Unlock()
		if stale {
			return errStateViewStale
		}

		var retry bool
		// The cache may wait for a block update, so open the view outside the pool lock.
		err := coreDB.ViewTemporal(ctx, func(coreTx kv.TemporalTx) error {
			view, err := cache.View(ctx, coreTx)
			if err != nil {
				return err
			}
			p.lock.Lock()
			defer p.lock.Unlock()
			if generation != p.stateGeneration || p.stateViewStale {
				retry = true
				return nil
			}
			if txns != nil {
				if err := p.senders.registerNewSenders(txns, p.logger); err != nil {
					return err
				}
				defer p.forgetUnusedSenders(senderIDsOf(txns))
			}
			return f(view)
		})
		if err != nil || !retry {
			return err
		}
	}
}

// Each request owns one admission record per input, in submission order through
// promotion. The installed entry keeps that input's discard reason even if
// another input shares its hash or the bounded discard cache evicts the hash.
type txnAdmission struct {
	txn                  *TxnSlot
	installed            *metaTxn
	evictions            []*metaTxn // pooled entries this input's penalty would remove in the current pass
	source               remoteSource
	frame                frameValidationResult
	sender               common.Address
	reason               txpoolcfg.DiscardReason
	fixedReason          txpoolcfg.DiscardReason // sidecar failure or SkippedAfterKZGFailure, preserved across retries
	conditionalReason    txpoolcfg.DiscardReason // preparation result to reuse if the input qualifies or its hash stays pooled
	local                bool
	checkedAccountSlots  bool // whether this pass reached the sender slot check
	needsPreparation     bool // prepare this SetCode or type-3 input if it passes policy
	prepareExtra         bool // check a rejected input in case it is pooled or becomes eligible at insertion
	pooledAtPrecheck     bool // the remote blob's original survives earlier planned penalties
	proofUsesEvictions   bool // the proof check may depend on slots a planned eviction would free
	canReuseSidecarCheck bool
}

type admissionBatch struct {
	txns                 []txnAdmission
	hasFrames            bool
	needsInitialPrecheck bool // stays fixed as individual inputs clear needsPreparation
	cellsByHash          blobCells
	legacyBlobProofs     bool // the batch started under the pre-Osaka proof rules
	conditionalPenalties bool // a later input may rely on a penalty that insertion can still cancel
}

// Any supplied sources must follow input order so a bad sidecar is attributed to the correct peer.
func newAdmissionBatch(txns TxnSlots, sources []remoteSource) admissionBatch {
	batch := admissionBatch{txns: make([]txnAdmission, len(txns.Txns))}
	for i, txn := range txns.Txns {
		a := &batch.txns[i]
		a.txn, a.sender, a.local = txn, txns.Senders.AddressAt(i), txns.IsLocal[i]
		if i < len(sources) {
			a.source = sources[i]
		}
		if batch.cellsByHash == nil && len(txn.BlobBundles) != 0 {
			batch.cellsByHash = make(blobCells)
		}
		switch txn.TxType() {
		case SetCodeTxnType, BlobTxnType:
			a.needsPreparation = true
			batch.needsInitialPrecheck = true
		case FrameTxnType:
			batch.hasFrames = true
		}
	}
	return batch
}

// Before insertion, reasons reads only the batch's own records. Once entries
// are installed, read the final results after promotion while still holding the
// pool lock so they include any replacements and evictions from this batch.
func (batch *admissionBatch) reasons() []txpoolcfg.DiscardReason {
	reasons := make([]txpoolcfg.DiscardReason, len(batch.txns))
	for i := range batch.txns {
		a := &batch.txns[i]
		reasons[i] = a.reason
		if a.installed != nil && a.installed.discardReason != txpoolcfg.NotSet {
			reasons[i] = a.installed.discardReason
		}
	}
	return reasons
}

// prepareTxns prechecks SetCode and type-3 blob inputs under the pool lock and
// prepares eligible inputs outside it. Admission keeps fixed rejections across
// retries and rechecks state-dependent decisions against a fresh view before
// applying sender penalties and inserting transactions.
func (p *TxPool) prepareTxns(ctx context.Context, txns TxnSlots, sources []remoteSource) (admissionBatch, error) {
	if err := txns.Valid(); err != nil {
		return admissionBatch{}, err
	}
	batch := newAdmissionBatch(txns, sources)
	batch.legacyBlobProofs = batch.cellsByHash != nil && !p.isOsaka()
	if !batch.needsInitialPrecheck {
		return batch, nil
	}
	initial := batch.txns
	err := p.withLockedState(ctx, nil, func(state kvcache.CacheView) error {
		view := admissionView{state: state, partial: true}
		// Register only the senders this precheck uses to avoid allocating IDs for
		// other inputs. Release unused IDs before unlocking because cancellation
		// can stop the request before admission registers the full batch.
		var senderIDs []uint64
		defer func() { p.forgetUnusedSenders(senderIDs) }()
		for i := range batch.txns {
			a := &batch.txns[i]
			if !a.needsPreparation {
				continue
			}
			a.pooledAtPrecheck = a.hasRemoteBlobs() && p.byHash[string(a.txn.IDHash[:])] != nil
			if i > 0 && a.pooledAtPrecheck {
				// An earlier penalty can evict the original, so the ordered pass must
				// check the copy's slots before its proof. Leave the rest of the batch
				// for that pass because a bad proof can skip later inputs from the same peer.
				initial = batch.txns[:i]
				break
			}
			a.txn.SenderID, a.txn.Traced = p.senders.getOrCreateID(a.sender, p.logger)
			senderIDs = append(senderIDs, a.txn.SenderID)
			if err := p.precheckCandidate(a, &batch, &view); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return admissionBatch{}, err
	}
	if err := p.prepareCandidates(ctx, initial, batch.cellsByHash); err != nil {
		return admissionBatch{}, err
	}
	return batch, nil
}

func (a txnAdmission) readyForPreparation() bool {
	return a.needsPreparation && a.reason == txpoolcfg.NotSet
}

func (a *txnAdmission) hasRemoteBlobs() bool {
	return !a.local && a.txn.HasBlobs()
}

// Check the nonce, balance and pool limits before expensive preparation and
// again if a skipped penalty changes the available slots. The caller holds the
// pool lock. Only the ordered passes account for earlier sender penalties.
func (p *TxPool) precheckCandidate(a *txnAdmission, batch *admissionBatch, view *admissionView) error {
	a.reason = txpoolcfg.NotSet
	if err := p.validateCandidate(a, view, batch.cellsByHash, false); err != nil {
		return err
	}
	return p.precheckBlobNonceGap(a, batch, view)
}

func (p *TxPool) wasNonceTooDistant(txn *TxnSlot) bool {
	reason, _ := p.discardReasonsLRU.Peek(string(txn.IDHash[:]))
	return reason == txpoolcfg.NonceTooDistant
}

func (p *TxPool) precheckBlobNonceGap(a *txnAdmission, batch *admissionBatch, view *admissionView) error {
	txn := a.txn
	if a.reason != txpoolcfg.NotSet || txn.TxType() != BlobTxnType || batch.hasFrames || p.cfg.MaxNonceGap == 0 {
		return nil
	}
	var distant bool
	if view.original != nil {
		distant = view.original.distant[txn.IDHash]
	} else {
		distant = p.wasNonceTooDistant(txn)
	}
	if !distant {
		return nil
	}
	all, _ := view.indexes(p)
	penalty := view.bySender[txn.SenderID]
	if penalty.retains(all.parkedFrame(txn.SenderID)) {
		return nil
	}
	nonce, _, _, err := p.senders.info(view.state, txn.SenderID)
	if err != nil || txn.Nonce <= nonce {
		return err
	}
	senderSlots := uint64(all.count(txn.SenderID) - penalty.count)
	if view.partial && len(batch.txns) > 1 && senderSlots > p.cfg.AccountSlots {
		// Until the penalties are final, another input can still evict these
		// predecessors. Prepare the blob only if it qualifies without them.
		senderSlots = 0
	}
	// Each remaining pooled entry can fill at most one position in the sender's
	// nonce chain. Count every other batch input as a possible predecessor too.
	predecessors := senderSlots + uint64(len(batch.txns)) - 1
	gap := txn.Nonce - nonce
	if gap > p.cfg.MaxNonceGap && gap-p.cfg.MaxNonceGap > predecessors {
		a.reason = txpoolcfg.NonceTooDistant
	}
	return nil
}

// SetCode signer recovery and type-3 sidecar verification run outside the pool
// lock. Retries reuse completed work until the proof format changes. While the
// pool and state stay unchanged, each preparation retry finishes or skips work
// for at least one more input.
func (p *TxPool) prepareCandidates(ctx context.Context, txns []txnAdmission, cells blobCells) error {
	var offenders, deferred kzgOffenders
	var needsNewPlan bool
	for i := range txns {
		a := &txns[i]
		if len(a.evictions) != 0 && offenders.skip(a.source) {
			// Skipping this input cancels its penalty. Later inputs may need the
			// slots it would have freed, so recheck them before preparing them.
			needsNewPlan = true
		}
		eligible := a.readyForPreparation()
		if (eligible || a.prepareExtra) && !needsNewPlan && (a.local || !deferred.skip(a.source)) {
			if err := ctx.Err(); err != nil {
				return err
			}
			p.prepareCandidate(a, cells, &offenders)
			if a.conditionalReason == txpoolcfg.UnmatchedBlobTxExt {
				// Pause preparation for this peer. If the failure no longer
				// applies on the next locked pass, its later inputs still need work.
				deferred.add(a.source)
			}
			if eligible {
				a.needsPreparation = false
			}
		}
		if !a.needsPreparation {
			// Restore fixed rejections even after a skipped penalty stops preparation.
			// Admission recomputes state-dependent reasons against a fresh view.
			a.reason = a.fixedReason
		}
		if a.reason == txpoolcfg.UnmatchedBlobTxExt && !a.local {
			offenders.add(a.source)
		}
	}
	return ctx.Err()
}

func (p *TxPool) prepareCandidate(a *txnAdmission, cells blobCells, offenders *kzgOffenders) {
	if !a.local && offenders.skip(a.source) {
		if a.prepareExtra {
			// Keep the policy rejection unless the input qualifies at insertion.
			// Without a conditional result, every retry requests the same work.
			a.conditionalReason = txpoolcfg.SkippedAfterKZGFailure
		} else {
			a.fixedReason = txpoolcfg.SkippedAfterKZGFailure
		}
		return
	}
	if a.conditionalReason != txpoolcfg.NotSet {
		return
	}
	reason := txpoolcfg.Success
	if a.txn.TxType() == SetCodeTxnType {
		p.recoverAuthorizations(a.txn)
	} else if !p.reusePooledSidecar(a.txn, cells) {
		reason = p.validateBlobSidecar(a.txn, cells)
	}
	// Pool membership and planned evictions can change across retries.
	// Keep the result separate until we know whether it applies.
	if a.prepareExtra || a.pooledAtPrecheck || a.proofUsesEvictions {
		a.conditionalReason = reason
	} else if reason != txpoolcfg.Success {
		a.fixedReason = reason
	}
}

// A skipped penalty can make these inputs eligible for preparation. Other
// rejections may change to Spammer but still need no preparation.
func (a *txnAdmission) mayQualifyAfterSkippedPenalty() bool {
	switch a.reason {
	case txpoolcfg.Spammer, txpoolcfg.BlobSlotsOverflow, txpoolcfg.BlobPoolOverflow, txpoolcfg.DelegatedTxnLimit, txpoolcfg.DelegatedNonceGap, txpoolcfg.NonceTooDistant:
		return true
	}
	return false
}

// New submissions are either all local or all remote. Only remote inputs
// can trigger sender penalties, so skipping a penalty cannot make a local
// input eligible in the same batch.
//
// Each hash occurs once in a gossip batch, so earlier inputs can remove a
// pooled original but cannot add another copy. Check the sidecar even for a
// rejected copy if the original may still be pooled at insertion.
// If preparation already requires a retry, wait for that pass before scheduling
// extra work for inputs that could qualify only if a penalty is skipped.
func (p *TxPool) planConditionalPreparation(txns []txnAdmission, firstRecheck int, preparing bool) (pending bool) {
	for i := range txns {
		a := &txns[i]
		a.prepareExtra = false
		if a.local || a.fixedReason != txpoolcfg.NotSet || a.reason == txpoolcfg.SkippedAfterKZGFailure {
			continue
		}
		if a.reason == txpoolcfg.NotSet || a.conditionalReason != txpoolcfg.NotSet {
			continue
		}
		mayBePooled := a.pooledAtPrecheck || (i >= firstRecheck && a.txn.HasBlobs() && p.byHash[string(a.txn.IDHash[:])] != nil)
		mayQualify := i >= firstRecheck && a.needsPreparation && a.mayQualifyAfterSkippedPenalty()
		if mayBePooled || (!preparing && mayQualify) {
			a.prepareExtra = true
			pending = true
		}
	}
	return pending
}

// Scope a pending or failed proof to its peer when the source is known.
type kzgOffenders struct {
	peers     [][64]byte
	allRemote bool // a failure without a peer ID extends the rule to all remote sources
}

func (o *kzgOffenders) skip(source remoteSource) bool {
	return o.allRemote || (len(o.peers) != 0 && source.peerID != nil && slices.Contains(o.peers, source.peerKey()))
}

func (o *kzgOffenders) add(source remoteSource) {
	if source.peerID != nil {
		o.peers = append(o.peers, source.peerKey())
	} else {
		o.allRemote = true
	}
}

// A bad proof can cause the pool to skip a later input from the same peer
// even if its hash is pooled or it would trigger a sender penalty. An input
// with a fixed sidecar rejection keeps its own reason.
func (a *txnAdmission) needsPeerCheck(checkSidecar bool) bool {
	return !a.local && a.fixedReason == txpoolcfg.NotSet &&
		(checkSidecar || a.reason == txpoolcfg.NotSet || a.reason == txpoolcfg.Spammer)
}

// Skip later inputs from this peer during validation only if the failure is
// certain to count in this pass. Otherwise insertion must decide.
func (p *TxPool) proofFailureApplies(txns []txnAdmission, i int, view *admissionView) bool {
	a := &txns[i]
	if a.conditionalReason != txpoolcfg.UnmatchedBlobTxExt {
		return false
	}
	// A copy can qualify on its own. A skipped eviction or the final nonce-gap
	// check can still change that decision, even while we hold the pool lock.
	if a.reason == txpoolcfg.NotSet && i < view.firstRecheck && !p.wasNonceTooDistant(a.txn) {
		return true
	}
	if !a.pooledAtPrecheck {
		return false
	}
	// Only an earlier blob at the same nonce can replace the pooled original.
	// A rejected input can still qualify if insertion skips a planned penalty.
	for j := range txns[:i] {
		prev := &txns[j]
		txn := prev.txn
		if txn.SenderID != a.txn.SenderID || txn.Nonce != a.txn.Nonce || !txn.HasBlobs() {
			continue
		}
		canQualify := prev.reason == txpoolcfg.NotSet || (j >= view.firstRecheck && prev.mayQualifyAfterSkippedPenalty())
		if !canQualify || p.belowPendingBlobFee(txn) {
			continue
		}
		original := p.byHash[string(a.txn.IDHash[:])]
		senderCountMayDrop := view.bySender[txn.SenderID].count != 0
		if p.checkReplacement(newMetaTxn(txn, prev.local, 0), original, senderCountMayDrop).reason == txpoolcfg.NotSet {
			return false
		}
	}
	return true
}

func (p *TxPool) validateTxns(batch *admissionBatch, state kvcache.CacheView) error {
	view := admissionView{state: state, firstRecheck: len(batch.txns)}
	var offenders, possibleOffenders kzgOffenders
	var hasRemoteBlobs bool
	for i := range batch.txns {
		a := &batch.txns[i]
		a.evictions = nil
		remoteBlob := a.hasRemoteBlobs()
		hasRemoteBlobs = hasRemoteBlobs || remoteBlob
		a.pooledAtPrecheck = remoteBlob && view.bySender[a.txn.SenderID].retains(p.byHash[string(a.txn.IDHash[:])])
		if a.needsPreparation {
			a.proofUsesEvictions = remoteBlob && i >= view.firstRecheck &&
				(view.bySender[a.txn.SenderID].count != 0 || view.evictedBlobs != 0)
			if err := p.precheckCandidate(a, batch, &view); err != nil {
				return err
			}
		}
		if batch.hasFrames && view.partial {
			// Frame batches have no later remote penalties to plan. Collect the
			// remaining eligible inputs and validate the batch after preparation.
			continue
		}
		if a.needsPeerCheck(a.pooledAtPrecheck) && offenders.skip(a.source) {
			a.reason = txpoolcfg.SkippedAfterKZGFailure
			continue
		}
		if a.reason == txpoolcfg.NotSet {
			if a.needsPreparation {
				// Plan later sender penalties assuming pending remote proofs pass.
				// Admission will recheck the plan before applying any eviction.
				if batch.hasFrames || remoteBlob {
					view.partial = true
				}
			} else if err := p.validateCandidate(a, &view, batch.cellsByHash, false); err != nil {
				return err
			}
		}
		if a.reason == txpoolcfg.Spammer {
			a.evictions = view.planSenderPenalty(p, a.txn.SenderID)
			// Only an earlier proof from the same peer can cancel this sender penalty.
			// Before the first such penalty, inputs can rely on planned evictions
			// and a bad proof can stop further work for its peer.
			if len(a.evictions) != 0 && i < view.firstRecheck && possibleOffenders.skip(a.source) {
				view.firstRecheck = i + 1
			}
			continue
		}
		if !remoteBlob {
			continue
		}
		if a.reason == txpoolcfg.UnmatchedBlobTxExt || p.proofFailureApplies(batch.txns, i, &view) {
			offenders.add(a.source)
		} else if i+1 < view.firstRecheck {
			// Once a penalty might be skipped, all later inputs already have
			// to allow for a different slot count.
			knownBad := (a.pooledAtPrecheck || a.reason == txpoolcfg.NotSet) && a.conditionalReason == txpoolcfg.UnmatchedBlobTxExt
			pendingProof := a.pooledAtPrecheck && a.conditionalReason == txpoolcfg.NotSet
			if knownBad || pendingProof {
				possibleOffenders.add(a.source)
			}
		}
	}
	preparing := false
	if batch.needsInitialPrecheck {
		if (view.partial || len(view.bySender) != 0) && !batch.hasFrames && p.cfg.MaxNonceGap != 0 {
			// Even a later penalty can remove a predecessor needed by an earlier blob.
			// Check the nonce gap again with all the evictions planned in this pass.
			for i := range batch.txns {
				if err := p.precheckBlobNonceGap(&batch.txns[i], batch, &view); err != nil {
					return err
				}
			}
		}
		// A nonce update can leave nothing to prepare. A pass that skipped validation
		// or assumed remote proofs would pass must still retry before insertion.
		preparing = view.partial || slices.ContainsFunc(batch.txns, txnAdmission.readyForPreparation)
	}
	batch.conditionalPenalties = view.firstRecheck < len(batch.txns)
	extra := hasRemoteBlobs && p.planConditionalPreparation(batch.txns, view.firstRecheck, preparing)
	if preparing || extra {
		return errPreparationRequired
	}
	return nil
}

// A candidate that passes validation keeps NotSet until insertion decides its result.
func (p *TxPool) validateCandidate(a *txnAdmission, view *admissionView, cells blobCells, unwinding bool) error {
	if a.txn.TxType() == FrameTxnType {
		if a.frame.validation == nil {
			a.reason = txpoolcfg.InvalidFrame
		} else if a.txn.HasBlobs() {
			// Frame simulation receives only the body. Pool usage can change between
			// passes, so recheck blob limits even for a verified sidecar. If the
			// sidecar still needs KZG verification, do it here under the pool lock.
			if reason := p.validateBlobTxn(a.txn, a.local, view); reason != txpoolcfg.Success {
				a.reason = reason
			} else if !a.canReuseSidecarCheck {
				canReuse := p.frameSidecarRulesStable()
				if reason := p.validateBlobSidecar(a.txn, cells); reason != txpoolcfg.Success {
					a.reason = reason
					a.fixedReason = reason
					return nil
				}
				a.canReuseSidecarCheck = canReuse
			}
		}
		return nil
	}
	reason, err := p.validateOrdinaryTxn(a, view, unwinding)
	if err != nil {
		if reason != txpoolcfg.ErrGetSenderInfo {
			return err
		}
		p.logger.Warn("[txpool] validateTxns: sender info", "err", err)
	}
	if reason != txpoolcfg.Success {
		a.reason = reason
	}
	return nil
}

// A locked admission pass counts the slots earlier sender penalties would free.
// Interrupted preparation can leave remote inputs queued, so each retry builds a
// fresh plan. The final pass keeps the lock through insertion, where each
// input's result determines whether its planned penalty applies.
type admissionView struct {
	state        kvcache.CacheView
	bySender     map[uint64]senderPenalty
	evictedBlobs uint64
	firstRecheck int // first input after a penalty that insertion can cancel, or the batch length
	partial      bool
	original     *admissionEntries
}

type admissionEntries struct {
	all        *BySenderAndNonce
	byHash     map[string]*metaTxn
	totalBlobs uint64
	distant    map[common.Hash]bool
}

func (v *admissionView) indexes(p *TxPool) (*BySenderAndNonce, map[string]*metaTxn) {
	if v.original != nil {
		return v.original.all, v.original.byHash
	}
	return p.all, p.byHash
}

// A proof failure confirmed at insertion can cause the pool to skip a later
// input from the same peer and cancel its sender penalty.
// Replan against the entries present before this batch, counting only the evictions
// that actually apply. Earlier insertions must not increase another input's slot count.
// The tree is copy-on-write. Only this batch's senders and hashes need map entries.
func (p *TxPool) captureAdmissionEntries(txns []txnAdmission) *admissionEntries {
	entries := &admissionEntries{
		all: &BySenderAndNonce{
			tree:              p.all.tree.Clone(),
			search:            p.all.search,
			senderIDTxnCount:  make(map[uint64]int),
			senderIDBlobCount: make(map[uint64]uint64),
			senderIDFrameTxn:  make(map[uint64]*metaTxn),
		},
		byHash:     make(map[string]*metaTxn),
		totalBlobs: p.totalBlobsInPool.Load(),
		distant:    make(map[common.Hash]bool),
	}
	for i := range txns {
		txn := txns[i].txn
		id := txn.SenderID
		if count := p.all.count(id); count != 0 {
			entries.all.senderIDTxnCount[id] = count
		}
		if count := p.all.blobCount(id); count != 0 {
			entries.all.senderIDBlobCount[id] = count
		}
		if frame := p.all.parkedFrame(id); frame != nil {
			entries.all.senderIDFrameTxn[id] = frame
		}
		// Converting to string inside the map lookup avoids an allocation on each miss.
		hash := txn.IDHash[:]
		if pooled := p.byHash[string(hash)]; pooled != nil {
			entries.byHash[string(hash)] = pooled
		}
		if txn.TxType() == BlobTxnType && p.cfg.MaxNonceGap != 0 && p.wasNonceTooDistant(txn) {
			entries.distant[txn.IDHash] = true
		}
	}
	return entries
}

// Each penalty walks the sender index from highest to lowest. It removes up to
// half the remaining entries and stops before a local transaction to preserve
// its nonce chain. The plan covers this sender's entries at or above lowest.
type senderPenalty struct {
	lowest *metaTxn
	count  int
	blobs  uint64
}

// retains reports whether an entry for this sender survives the planned evictions.
// A remote copy is exempt from sender slot limits only while its original stays pooled.
func (s senderPenalty) retains(mt *metaTxn) bool {
	return mt != nil && (s.lowest == nil || SortByNonceLess(mt, s.lowest))
}

// In an all-remote batch, only a pooled duplicate can pass the slot check
// for an over-limit sender. Such a duplicate leaves the pooled entry in place.
func (v *admissionView) planSenderPenalty(p *TxPool, senderID uint64) []*metaTxn {
	all, _ := v.indexes(p)
	removed := v.bySender[senderID]
	count := (all.count(senderID) - removed.count) / 2
	if count == 0 {
		return nil
	}
	var evictions []*metaTxn
	all.descendBelow(senderID, removed.lowest, func(mt *metaTxn) bool {
		if mt.subPool&IsLocal != 0 {
			return false
		}
		blobs := uint64(len(mt.TxnSlot.GetBlobHashes()))
		removed.lowest = mt
		removed.count++
		removed.blobs += blobs
		evictions = append(evictions, mt)
		v.evictedBlobs += blobs
		count--
		return count > 0
	})
	if len(evictions) == 0 {
		return nil
	}
	if v.bySender == nil {
		v.bySender = make(map[uint64]senderPenalty)
	}
	v.bySender[senderID] = removed
	return evictions
}

const localAdmissionTimeout = 30 * time.Second

// AddLocalTxns expects callers to set every IsLocal flag to true.
// Submit remote transactions separately through AddRemoteTxns.
//
// When the error is nil, AddLocalTxns returns one result per input in order.
// Success means the entry added by that input was still pooled after promotion.
// For a local input, DuplicateHash means it passed validation and its hash
// was already pooled at insertion.
func (p *TxPool) AddLocalTxns(ctx context.Context, newTxns TxnSlots) ([]txpoolcfg.DiscardReason, error) {
	ctx, cancel := context.WithTimeout(ctx, localAdmissionTimeout)
	defer cancel()
	// The first state batch can arrive before persisted transactions are restored.
	// Admission must see those transactions for nonce and replacement checks.
	if !p.Started() {
		return nil, errPoolNotReady
	}
	reasons, err := p.addNewTxns(ctx, newTxns, nil)
	if errors.Is(err, errStateViewStale) {
		return nil, errPoolNotReady
	}
	return reasons, err
}

func (p *TxPool) waitForStateRecovery(ctx context.Context) error {
	if p.waitForCondition(ctx, nil, func() bool {
		p.lock.Lock()
		defer p.lock.Unlock()
		return !p.stateViewStale
	}) {
		return nil
	}
	return ctx.Err()
}

func (p *TxPool) waitForCondition(ctx context.Context, stop <-chan struct{}, ready func() bool) bool {
	for {
		// Subscribe before checking the condition so a concurrent update cannot be missed.
		changed := p.stateChanged.Signaled()
		if ready() {
			return true
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return false
		case <-stop:
			return ready()
		}
	}
}

// Preparing a deferred input preserves earlier frame simulations. Admission rechecks
// their generation before using them. Any new simulation shares the original deadline.
// Returning errStateViewStale lets the caller wait for recovery outside that budget.
func (p *TxPool) addNewTxns(ctx context.Context, newTxns TxnSlots, sources []remoteSource) ([]txpoolcfg.DiscardReason, error) {
	batch, err := p.prepareTxns(ctx, newTxns, sources)
	if err != nil {
		return nil, err
	}
	simulationCtx := ctx
	if batch.hasFrames {
		var cancel context.CancelFunc
		simulationCtx, cancel = context.WithTimeout(ctx, frameValidationTimeout)
		defer cancel()
	}
	var frameGeneration uint64
	needFrameSimulation := batch.hasFrames
	for {
		if needFrameSimulation {
			p.lock.Lock()
			stale := p.stateViewStale
			p.lock.Unlock()
			if stale {
				return nil, errStateViewStale
			}
			frameGeneration = p.prepareFrames(simulationCtx, &batch)
			needFrameSimulation = false
		}
		var reasons []txpoolcfg.DiscardReason
		err = p.withLockedState(ctx, &newTxns, func(cacheView kvcache.CacheView) error {
			if batch.hasFrames {
				if err := p.applyFrameValidation(simulationCtx, batch.txns, frameGeneration, cacheView); err != nil {
					return err
				}
			}
			if err := p.validateTxns(&batch, cacheView); err != nil {
				return err
			}
			if batch.legacyBlobProofs && p.isOsaka() {
				return errBlobProofFormatChanged
			}
			announcements, err := p.addTxns(cacheView, &batch, false)
			if len(sources) != 0 {
				p.kickKZGOffenders(ctx, batch.txns)
			}
			if err != nil {
				return err
			}
			reasons = batch.reasons()
			p.notifyPendingTxns(announcements)
			return nil
		})
		switch {
		case errors.Is(err, errBlobProofFormatChanged):
			// Osaka changes the proof format for every blob transaction. Recheck
			// the whole batch because peer skips and sender penalties can change too.
			batch = newAdmissionBatch(newTxns, sources)
			needFrameSimulation = batch.hasFrames
		case errors.Is(err, errPreparationRequired):
			if err := p.prepareCandidates(ctx, batch.txns, batch.cellsByHash); err != nil {
				return nil, err
			}
		case errors.Is(err, errFrameStateChanged):
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			needFrameSimulation = true
		default:
			return reasons, err
		}
	}
}

func (p *TxPool) chainDB() (kv.TemporalRoDB, kvcache.Cache) {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p._chainDB, p._stateCache
}

// Once insertion starts, we cannot release the lock for more preparation.
// Any SetCode or blob input that becomes eligible must already have a
// preparation result, which may be a peer skip.
func (p *TxPool) recheckAfterSkippedPenalty(a *txnAdmission, batch *admissionBatch, view *admissionView) error {
	if a.fixedReason != txpoolcfg.NotSet || a.reason == txpoolcfg.SkippedAfterKZGFailure {
		return nil
	}
	a.evictions = nil
	// A skipped eviction can turn a later rejection into Spammer, but it cannot
	// fund an account or restore a spent nonce. A fresh account read could make
	// an unprepared input eligible after insertion has already applied penalties.
	if a.reason != txpoolcfg.NotSet && !a.mayQualifyAfterSkippedPenalty() {
		if a.checkedAccountSlots && p.exceedsAccountSlots(a.txn, view) {
			a.reason = txpoolcfg.Spammer
		}
		return nil
	}
	if err := p.precheckCandidate(a, batch, view); err != nil {
		return err
	}
	if a.readyForPreparation() && a.conditionalReason == txpoolcfg.NotSet {
		return fmt.Errorf("missing preparation after skipped sender penalty for %x", a.txn.IDHash)
	}
	return nil
}

// addTxns records insertion results in input order. The caller holds the pool lock,
// so the block number and pending fees stay stable for the batch. On reload, addTxns
// queues rows rejected at insertion for deletion. discardLocked queues rows for
// transactions evicted later.
func (p *TxPool) addTxns(cacheView kvcache.CacheView, batch *admissionBatch, fromDB bool) (Announcements, error) {
	blockNum := p.lastSeenBlock.Load()
	// Refresh senders after inserting the batch so their nonce-chain and balance
	// checks account for all accepted transactions in the batch.
	sendersWithChangedState := map[uint64]struct{}{}
	announcements := Announcements{}
	policy := admissionView{state: cacheView}
	if batch.conditionalPenalties {
		policy.original = p.captureAdmissionEntries(batch.txns)
	}
	var offenders kzgOffenders
	var recheckPolicy bool
	var admissionErr error
	for i := range batch.txns {
		a := &batch.txns[i]
		txn := a.txn
		if recheckPolicy {
			if admissionErr = p.recheckAfterSkippedPenalty(a, batch, &policy); admissionErr != nil {
				break
			}
		}
		found := p.byHash[string(txn.IDHash[:])]
		// The transaction hash does not cover the sidecar. While the original
		// is pooled, the remote copy's sidecar result takes precedence over a
		// policy rejection. Once the original is gone, the sidecar matters
		// only if the copy qualifies on its own.
		conditionalSidecar := a.conditionalReason != txpoolcfg.NotSet && a.fixedReason == txpoolcfg.NotSet && a.hasRemoteBlobs()
		useSidecar := conditionalSidecar && (found != nil || a.reason == txpoolcfg.NotSet)
		switch {
		case a.needsPeerCheck(useSidecar) && offenders.skip(a.source):
			a.reason = txpoolcfg.SkippedAfterKZGFailure
		case useSidecar && a.conditionalReason == txpoolcfg.Success:
			a.reason = txpoolcfg.NotSet
		case useSidecar:
			a.reason = a.conditionalReason
		}
		if !a.local && a.reason == txpoolcfg.UnmatchedBlobTxExt {
			offenders.add(a.source)
		}
		if a.reason == txpoolcfg.Spammer {
			if policy.original != nil {
				a.evictions = policy.planSenderPenalty(p, a.txn.SenderID)
			}
			for _, mt := range a.evictions {
				// The sender index deletes by nonce, so a second discard can remove the replacement.
				if mt.discardReason == txpoolcfg.NotSet {
					p.removeFromSubPool(mt, "punishSpammer")
					p.discardLocked(mt, txpoolcfg.Spammer)
				}
			}
		} else if len(a.evictions) != 0 {
			// A peer skip or a sidecar result canceled the planned penalty.
			// Later inputs cannot rely on the slots it would have freed.
			a.evictions = nil
			recheckPolicy = true
		}
		if a.reason != txpoolcfg.NotSet {
			continue
		}
		if found != nil {
			a.reason = txpoolcfg.DuplicateHash
			// A local resubmission can help the pooled transaction propagate again.
			if !fromDB && a.local && (found.currentSubPool == PendingSubPool || found.currentSubPool == BaseFeeSubPool) {
				announcements.Append(found.TxnSlot.TxType(), found.TxnSlot.Size, found.TxnSlot.IDHash[:])
			}
			continue
		}
		if dbg.AssertEnabled && txn.SenderID == 0 {
			panic("senderID can't be zero")
		}
		// Checked again here: the pool now holds the earlier txns of the batch.
		if !fromDB && txn.HasBlobs() {
			if reason := p.blobLimitReason(txn, a.local, &admissionView{}); reason != txpoolcfg.Success {
				a.reason = reason
				continue
			}
		}
		if a.frame.validation != nil {
			// Inputs can share a slot. Attach this result after the duplicate check so
			// a pooled frame keeps the validation that matches its payer reservation.
			txn.frameValidation = a.frame.validation
		}
		mt := newMetaTxn(txn, a.local, blockNum)
		if reason := p.addLocked(mt, &announcements, batch.cellsByHash); reason != txpoolcfg.NotSet {
			if fromDB {
				mt.TxnSlot = &TxnSlot{IDHash: txn.IDHash, SenderID: txn.SenderID}
				p.deletedTxns = append(p.deletedTxns, mt)
			}
			a.reason = reason
			continue
		}
		a.installed, a.reason = mt, txpoolcfg.Success
		if txn.Traced {
			p.logger.Info(fmt.Sprintf("TX TRACING: schedule sendersWithChangedState idHash=%x senderId=%d", txn.IDHash, mt.TxnSlot.SenderID))
		}
		sendersWithChangedState[mt.TxnSlot.SenderID] = struct{}{}
	}

	var err error
	for senderID := range sendersWithChangedState {
		// For freshly submitted transactions, initialize the dormancy timer if this sender
		// has no existing entry. We use blockNum (the current chain tip) as the baseline so
		// the sender gets the full dormancy grace period from the moment of first submission.
		if _, ok := p.senderLastActivity[senderID]; !ok {
			p.senderLastActivity[senderID] = blockNum
		}
		if err = p.refreshSender(cacheView, senderID); err != nil {
			break
		}
	}

	if err == nil {
		err = p.promote(cacheView, p.pendingBaseFee.Load(), p.pendingBlobFee.Load(), &announcements)
	}
	if admissionErr != nil {
		err = errors.Join(admissionErr, err)
	}
	return announcements, err
}

// addTxnsOnNewBlock returns transactions from unwound blocks to the pool so they
// can be mined again. It uses the announced height for restored entries and sender
// activity. The pool publishes that height in lastSeenBlock only after the locked
// part of the block update succeeds.
func (p *TxPool) addTxnsOnNewBlock(blockNum uint64, cacheView kvcache.CacheView, stateChanges *remoteproto.StateChangeBatch,
	newTxns TxnSlots, cells blobCells, stateVersion uint64,
) (Announcements, error) {
	if dbg.AssertEnabled {
		for _, txn := range newTxns.Txns {
			if txn.SenderID == 0 {
				panic("senderID can't be zero")
			}
		}
	}
	sendersWithActivity := map[uint64]struct{}{}
	announcements := Announcements{}
	for i, txn := range newTxns.Txns {
		if _, ok := p.byHash[string(txn.IDHash[:])]; ok {
			continue
		}
		mt := newMetaTxn(txn, newTxns.IsLocal[i], blockNum)
		if reason := p.addLocked(mt, &announcements, cells); reason != txpoolcfg.NotSet {
			p.deletedTxns = append(p.deletedTxns, mt)
			continue
		}
		sendersWithActivity[mt.TxnSlot.SenderID] = struct{}{}
	}
	for _, changesList := range stateChanges.ChangeBatch {
		for _, change := range changesList.Changes {
			switch change.Action {
			case remoteproto.Action_UPSERT, remoteproto.Action_UPSERT_CODE, remoteproto.Action_CODE, remoteproto.Action_REMOVE:
				addr := gointerfaces.ConvertH160toAddress(change.Address)
				id, ok := p.senders.getID(addr)
				if !ok {
					continue
				}
				sendersWithActivity[id] = struct{}{}
			}
		}
	}

	sendersToRefresh := map[uint64]uint64{}
	if stateChanges.StateChangesIncomplete {
		// Omitted account changes can leave mined transactions in the pool,
		// so stale pooled costs can block frame payer reservations.
		for senderID := range p.all.senderIDTxnCount {
			sendersToRefresh[senderID] = 0
		}
	} else {
		maps.Copy(sendersToRefresh, p.sendersToRefreshUntil)
	}

	for senderID := range sendersWithActivity {
		delete(sendersToRefresh, senderID)
		// Restored transactions and announced account changes both count as sender activity.
		p.senderLastActivity[senderID] = blockNum
		if err := p.refreshSender(cacheView, senderID); err != nil {
			return announcements, err
		}
	}

	// Rechecking eligibility alone must not extend the dormancy timer.
	for senderID := range sendersToRefresh {
		if err := p.refreshSender(cacheView, senderID); err != nil {
			return announcements, err
		}
	}
	maps.DeleteFunc(p.sendersToRefreshUntil, func(_ uint64, requiredVersion uint64) bool {
		return requiredVersion <= stateVersion
	})
	if stateVersion < stateChanges.StateVersionId {
		for senderID := range sendersWithActivity {
			if p.all.hasTxns(senderID) {
				p.sendersToRefreshUntil[senderID] = max(p.sendersToRefreshUntil[senderID], stateChanges.StateVersionId)
			}
		}
	}
	p.lastAnnouncedVersion = stateChanges.StateVersionId
	return announcements, nil
}

func (p *TxPool) setBaseFee(baseFee uint64) (uint64, bool) {
	changed := false
	if baseFee > 0 {
		changed = baseFee != p.pendingBaseFee.Load()
		p.pendingBaseFee.Store(baseFee)
	}
	return p.pendingBaseFee.Load(), changed
}

func (p *TxPool) setBlobFee(blobFee uint64) {
	if blobFee > 0 {
		p.pendingBlobFee.Store(blobFee)
	}
}

// setPendingBaseFeeOnQueues propagates the pending base fee to all sub-pool comparators.
func (p *TxPool) setPendingBaseFeeOnQueues(fee uint256.Int) {
	p.pending.best.pendingBaseFee = fee
	p.pending.worst.pendingBaseFee = fee
	p.baseFee.best.pendingBaseFee = fee
	p.baseFee.worst.pendingBaseFee = fee
	p.queued.best.pendingBaseFee = fee
	p.queued.worst.pendingBaseFee = fee
}

// removeFromSubPool removes a metaTxn from whichever sub-pool it currently belongs to.
func (p *TxPool) removeFromSubPool(mt *metaTxn, reason string) {
	switch mt.currentSubPool {
	case PendingSubPool:
		p.pending.Remove(mt, reason, p.logger)
	case BaseFeeSubPool:
		p.baseFee.Remove(mt, reason, p.logger)
	case QueuedSubPool:
		p.queued.Remove(mt, reason, p.logger)
	}
}

// updateInSubPool notifies the sub-pool that a metaTxn's ephemeral fields have changed.
func (p *TxPool) updateInSubPool(mt *metaTxn) {
	switch mt.currentSubPool {
	case PendingSubPool:
		p.pending.Updated(mt)
	case BaseFeeSubPool:
		p.baseFee.Updated(mt)
	case QueuedSubPool:
		p.queued.Updated(mt)
	}
}

// Even the queued subpool requires blobs to cover the pending blob base fee.
func (p *TxPool) belowPendingBlobFee(txn *TxnSlot) bool {
	return txn.HasBlobs() && txn.GetBlobFeeCap().LtUint64(p.pendingBlobFee.Load())
}

func (p *TxPool) addLocked(mt *metaTxn, announcements *Announcements, cells blobCells) txpoolcfg.DiscardReason {
	found, _ := p.all.tree.Get(mt)
	if mt.TxnSlot.TxType() == FrameTxnType {
		if reason := p.checkFrameAdmission(mt.TxnSlot, found); reason != txpoolcfg.NotSet {
			return reason
		}
	}
	if found != nil {
		decision := p.checkReplacement(mt, found, false)
		if decision.rebroadcast {
			// A local replacement attempt can help the existing transaction propagate.
			announcements.Append(found.TxnSlot.TxType(), found.TxnSlot.Size, found.TxnSlot.IDHash[:])
		}
		if decision.reason != txpoolcfg.NotSet {
			return decision.reason
		}
	}

	if p.belowPendingBlobFee(mt.TxnSlot) {
		return txpoolcfg.FeeTooLow
	}

	// Do not allow transaction from this same (sender + nonce) if sender has existing pooled authorization as authority
	senderAddr, ok := p.senders.senderID2Addr[mt.TxnSlot.SenderID]
	if !ok {
		p.logger.Info("senderID not registered, discarding transaction for safety")
		return txpoolcfg.InvalidSender
	}
	if owner, ok := p.auths[AuthAndNonce{senderAddr, mt.TxnSlot.Nonce}]; ok && owner != found {
		return txpoolcfg.ErrAuthorityReserved
	}

	// Check if we have txn with same authorization in the pool
	if mt.TxnSlot.TxType() == SetCodeTxnType {
		for _, a := range mt.TxnSlot.AuthAndNonces {
			// Self authorization nonce should be senderNonce + 1
			if a.authority == senderAddr && a.nonce != mt.TxnSlot.Nonce+1 {
				p.logger.Debug("Self authorization nonce should be senderNonce + 1", "authority", a.authority, "txn", fmt.Sprintf("%x", mt.TxnSlot.IDHash))
				// This pool rule is stricter than execution. Its rejection depends only on
				// the transaction, so cache it to avoid repeating authorization recovery.
				p.discardReasonsLRU.Add(string(mt.TxnSlot.IDHash[:]), txpoolcfg.InvalidAuthorizationNonce)
				return txpoolcfg.InvalidAuthorizationNonce
			}
			if owner, ok := p.auths[AuthAndNonce{a.authority, a.nonce}]; ok && owner != found {
				p.logger.Debug("setCodeTxn ", "duplicateAuthority", a.authority, "nonce", a.nonce, "txn", fmt.Sprintf("%x", mt.TxnSlot.IDHash))
				return txpoolcfg.ErrAuthorityReserved
			}
		}
	}

	if found != nil {
		p.removeFromSubPool(found, "add")
		p.discardLocked(found, txpoolcfg.ReplacedByHigherTip)
	}
	if mt.TxnSlot.TxType() == SetCodeTxnType {
		for _, a := range mt.TxnSlot.AuthAndNonces {
			p.auths[AuthAndNonce{a.authority, a.nonce}] = mt
		}
	}

	mt.TxnSlot.ensureSize()
	hashStr := string(mt.TxnSlot.IDHash[:])
	p.byHash[hashStr] = mt
	p.reserveFrame(mt.TxnSlot)
	p.discardReasonsLRU.Remove(hashStr)
	p.frameRejections.Remove(hashStr)

	if replaced := p.all.replaceOrInsert(mt, p.logger); replaced != nil {
		if dbg.AssertEnabled {
			panic("must never happen")
		}
	}

	if mt.subPool&IsLocal != 0 {
		p.isLocalLRU.Add(hashStr, struct{}{})
	}
	// Restored frames wait outside the sub-pools until simulation establishes
	// their payer reservation. New submissions must already have a validation result.
	if mt.TxnSlot.TxType() != FrameTxnType || mt.TxnSlot.frameValidation != nil {
		p.addQueued(mt, "addLocked")
	}
	if blobHashes := mt.TxnSlot.GetBlobHashes(); len(blobHashes) > 0 {
		t := p.totalBlobsInPool.Load()
		p.totalBlobsInPool.Store(t + uint64(len(blobHashes)))
		for i, b := range blobHashes {
			bundle := mt.TxnSlot.BlobBundles[i]
			bundle.Cells = cells[b]
			p.blobs.put(b, mt.TxnSlot.IDHash, bundle)
		}
	}

	// Remove from mined cache as we are now "resurrecting" it to a sub-pool
	p.deleteMinedBlobTxn(hashStr)
	return txpoolcfg.NotSet
}

func (p *TxPool) addQueued(mt *metaTxn, reason string) {
	p.queued.Add(mt, reason, p.logger)
	id := mt.TxnSlot.SenderID
	p.sendersToRefreshUntil[id] = max(p.sendersToRefreshUntil[id], p.lastAnnouncedVersion)
}

// discardLocked removes the entry from the pool indexes and queues its database
// row for deletion on flush. Finish iterating p.all before calling it.
func (p *TxPool) discardLocked(mt *metaTxn, reason txpoolcfg.DiscardReason) {
	mt.discardReason = reason
	p.releaseFrame(mt.TxnSlot)
	if frame, ok := mt.TxnSlot.Txn.(*types.FrameTransaction); ok {
		p.frameAccountsToRefresh[frame.SenderAddress] = struct{}{}
	}
	hashStr := string(mt.TxnSlot.IDHash[:])
	delete(p.byHash, hashStr)
	p.deletedTxns = append(p.deletedTxns, mt)
	p.all.delete(mt, reason, p.logger)
	if !p.all.hasTxns(mt.TxnSlot.SenderID) {
		delete(p.sendersToRefreshUntil, mt.TxnSlot.SenderID)
	}
	p.discardReasonsLRU.Add(hashStr, reason)
	if mt.TxnSlot.HasBlobs() {
		blobHashes := mt.TxnSlot.GetBlobHashes()
		t := p.totalBlobsInPool.Load()
		p.totalBlobsInPool.Store(t - uint64(len(blobHashes)))
		p.blobs.remove(mt.TxnSlot.IDHash, blobHashes)
	}
	if mt.TxnSlot.TxType() == SetCodeTxnType {
		for _, a := range mt.TxnSlot.AuthAndNonces {
			delete(p.auths, a)
		}
	}
}

// sweepDormantQueued evicts a sender's queued transactions once its dormancy timer expires.
// It also removes timers for senders that have left the queued sub-pool.
//
// The dormancy threshold is expressed in blocks, not wall-clock time. It is computed as:
//
//	dormancyBlocks = QueuedDormancyDuration / avgBlockTimeMs  (EWMA of real block-to-block intervals)
//
// This means dormancyBlocks adapts to actual network conditions. On Ethereum mainnet the
// configured 3 h maps to ~900 blocks at the seeded 12 s/block, but once the node reaches
// chain tip and the EWMA updates with real inter-block timings (~13 s on mainnet due to
// missed slots), dormancyBlocks converges to ~830. In wall-clock terms the dormancy
// remains ~3 h; only the block count changes. The log line includes "avgBlockMs" so the
// derivation is transparent without needing to inspect the source.
//
// During fast-sync the EWMA does not update: inter-block gaps as seen by the txpool exceed
// the 10-min filter, so the block time stays at the 12 s seed and dormancyBlocks stays at 900.
//
// Returns the number of senders evicted and the current queued pool size (for interval tuning).
// Must NOT be called while holding p.lock; it acquires the lock internally.
func (p *TxPool) sweepDormantQueued(ctx context.Context, currentBlock uint64, logger log.Logger) (evictedSenders, queuedLen int) {
	if p.cfg.QueuedDormancyDuration <= 0 {
		return 0, 0
	}

	// Compute the dormancy threshold in blocks using the current EWMA block time.
	avgMs := p.avgBlockTimeMs.Load()
	if avgMs <= 0 {
		avgMs = 12_000
	}
	dormancyBlocks := uint64(p.cfg.QueuedDormancyDuration.Milliseconds()) / uint64(avgMs)
	if dormancyBlocks == 0 {
		dormancyBlocks = 1
	}

	var snapshot map[uint64]uint64

	func() {
		p.lock.Lock()
		defer p.lock.Unlock()

		for senderID, lastBlock := range p.senderLastActivity {
			// Self-healing: remove map entries for senders no longer in the queued pool.
			hasQueued := false
			p.all.ascend(senderID, func(mt *metaTxn) bool {
				if mt.currentSubPool == QueuedSubPool {
					hasQueued = true
					return false
				}
				return true
			})
			if !hasQueued {
				delete(p.senderLastActivity, senderID)
				continue
			}

			// Skip senders still within their grace period.
			if currentBlock <= lastBlock || currentBlock-lastBlock <= dormancyBlocks {
				continue
			}

			// Collect queued txns for this sender then evict.
			var toEvict []*metaTxn
			p.all.ascend(senderID, func(mt *metaTxn) bool {
				if mt.currentSubPool == QueuedSubPool {
					toEvict = append(toEvict, mt)
				}
				return true
			})
			for _, mt := range toEvict {
				p.queued.Remove(mt, "dormant sender", logger)
				p.discardLocked(mt, txpoolcfg.QueuedDormant)
			}
			delete(p.senderLastActivity, senderID)
			evictedSenders++
			logger.Debug(
				"[txpool] evicted dormant queued sender",
				"senderID", senderID,
				"txns", len(toEvict),
				"dormantBlocks", currentBlock-lastBlock,
				"dormancyThreshold", dormancyBlocks,
			)
		}

		queuedLen = p.queued.Len()

		// Copy the map under the pool lock so later updates cannot change what this sweep writes.
		snapshot = make(map[uint64]uint64, len(p.senderLastActivity))
		maps.Copy(snapshot, p.senderLastActivity)
	}()

	if evictedSenders > 0 {
		// dormancyBlocks is derived from the EWMA block time (avgMs): dormancyBlocks = QueuedDormancyDuration / avgMs.
		// It adapts to real network conditions (e.g. mainnet averages ~13 s/block due to missed slots, not 12 s),
		// so dormancyBlocks may differ slightly from the naive 3 h / 12 s = 900 value. avgBlockMs is logged
		// alongside dormancyBlocks so the derivation is transparent without needing to inspect the source.
		logger.Info(
			"[txpool] dormancy sweep evicted senders from queued pool",
			"senders", evictedSenders,
			"block", currentBlock,
			"dormancyBlocks", dormancyBlocks,
			"avgBlockMs", avgMs,
		)
	}

	// Persist the snapshot outside the lock. At sweep frequency (~10 min) this is cheap;
	// a 10-min staleness window is negligible against the 3 h dormancy grace period.
	if err := p.poolDB.Update(ctx, func(tx kv.RwTx) error {
		return SaveSenderLastActivity(tx, snapshot)
	}); err != nil {
		logger.Warn("[txpool] failed to persist sender last activity", "err", err)
	}

	return evictedSenders, queuedLen
}

// nextDormancySweepInterval computes the wall-clock delay until the next dormancy sweep.
//
// Base interval = QueuedDormancyDuration / 10 so that ~10 sweeps occur per dormancy period.
// Pressure factor: if the queued pool is >50% or >80% full, sweep more aggressively.
// Back-off: after a clean sweep (no evictions) the interval is stretched by 1.5× (up to 4×
// the base) to avoid spinning when the pool is stable.
// All results are clamped to [30 s, 10 min].
func (p *TxPool) nextDormancySweepInterval(backoff *float64, lastEvicted, queuedLen int) time.Duration {
	if p.cfg.QueuedDormancyDuration <= 0 {
		return 24 * time.Hour // effectively disabled
	}

	base := p.cfg.QueuedDormancyDuration / 10

	// Pressure factor based on queued pool fill ratio.
	pressure := 1.0
	if cap := p.cfg.QueuedSubPoolLimit; cap > 0 {
		fill := float64(queuedLen) / float64(cap)
		switch {
		case fill > 0.8:
			pressure = 0.25 // 4× faster when >80% full
		case fill > 0.5:
			pressure = 0.5 // 2× faster when >50% full
		}
	}

	// Back-off: grow on clean sweeps, reset on evictions.
	if lastEvicted == 0 {
		*backoff = min(*backoff*1.5, 4.0)
	} else {
		*backoff = 1.0
	}

	// Clamp to [30 s, 10 min].
	interval := time.Duration(float64(base) * pressure * *backoff)
	interval = max(interval, 30*time.Second)
	interval = min(interval, 10*time.Minute)
	return interval
}

func (p *TxPool) GetBlobs(blobHashes []common.Hash) []PoolBlobBundle {
	return p.blobs.get(blobHashes)
}

// Cache recently mined blobs in anticipation of reorg, delete finalized ones
func (p *TxPool) processMinedFinalizedBlobs(minedTxns []*TxnSlot, minedBlock, finalizedBlock uint64) {
	p.lastFinalizedBlock.Store(finalizedBlock)
	// A retry may repeat already-applied transaction changes. Keep each cached
	// blob transaction in only one block bucket.
	for _, txn := range minedTxns {
		if !txn.HasBlobs() {
			continue
		}
		hash := string(txn.IDHash[:])
		// Mined txns arrive without blobs; the pooled or an earlier cached copy still has them.
		if pooled, ok := p.byHash[hash]; ok {
			txn = pooled.TxnSlot
		} else if queued, ok := p.unprocessedRemoteByHash[hash]; ok {
			full := *queued
			txn = &full
		} else if cached, ok := p.minedBlobTxnsByHash[hash]; ok {
			txn = cached.TxnSlot
		}
		p.deleteMinedBlobTxn(hash)
		mt := &metaTxn{TxnSlot: txn, minedBlockNum: minedBlock, bestIndex: len(p.minedBlobTxnsByBlock[minedBlock])}
		p.minedBlobTxnsByBlock[minedBlock] = append(p.minedBlobTxnsByBlock[minedBlock], mt)
		p.minedBlobTxnsByHash[hash] = mt
	}

	// Remove blobs of finalized blocks, and of blocks too deep to reorg, after the re-mined txns took their copies.
	for b, mts := range p.minedBlobTxnsByBlock {
		if (finalizedBlock > 0 && b <= finalizedBlock) || b+dbg.MaxReorgDepth < minedBlock {
			for _, mt := range mts {
				delete(p.minedBlobTxnsByHash, string(mt.TxnSlot.IDHash[:]))
			}
			delete(p.minedBlobTxnsByBlock, b)
		}
	}
}

// Delete individual hash entries from minedBlobTxns cache
func (p *TxPool) deleteMinedBlobTxn(hash string) {
	mt, exists := p.minedBlobTxnsByHash[hash]
	if !exists {
		return
	}
	items := p.minedBlobTxnsByBlock[mt.minedBlockNum]
	last := len(items) - 1
	if mt.bestIndex != last {
		moved := items[last]
		items[mt.bestIndex] = moved
		moved.bestIndex = mt.bestIndex
	}
	items[last] = nil
	items = items[:last]
	p.minedBlobTxnsByBlock[mt.minedBlockNum] = items
	mt.bestIndex = -1
	delete(p.minedBlobTxnsByHash, hash)
}

func (p *TxPool) NonceFromAddress(addr [20]byte) (nonce uint64, inPool bool) {
	p.lock.Lock()
	defer p.lock.Unlock()
	senderID, found := p.senders.getID(addr)
	if !found {
		return 0, false
	}
	return p.all.nonce(senderID)
}

// removeMined - apply new highest block (or batch of blocks)
//
// 1. New best block arrives, which potentially changes the balance and the nonce of some senders.
// We use senderIds data structure to find relevant senderId values, and then use senders data structure to
// modify state_balance and state_nonce, potentially remove some elements (if transaction with some nonce is
// included into a block), and finally, walk over the transaction records and update SubPool fields depending on
// the actual presence of nonce gaps and what the balance is.
func (p *TxPool) removeMined(byNonce *BySenderAndNonce, minedTxns []*TxnSlot) error {
	noncesToRemove := map[uint64]uint64{}
	for _, txn := range minedTxns {
		nonce, ok := noncesToRemove[txn.SenderID]
		if !ok || txn.Nonce > nonce {
			noncesToRemove[txn.SenderID] = txn.Nonce // TODO: after 7702 nonce can be incremented more than once, may affect this
		}
	}

	var toDel []*metaTxn // can't delete items while iterate them

	discarded := 0

	for senderID, nonce := range noncesToRemove {
		byNonce.ascend(senderID, func(mt *metaTxn) bool {
			if mt.TxnSlot.Nonce > nonce {
				if mt.TxnSlot.Traced {
					p.logger.Debug("[txpool] removing mined, cmp nonces", "tx.nonce", mt.TxnSlot.Nonce, "sender.nonce", nonce)
				}

				return false
			}

			if mt.TxnSlot.Traced {
				p.logger.Info("TX TRACING: removeMined", "idHash", fmt.Sprintf("%x", mt.TxnSlot.IDHash), "senderId", mt.TxnSlot.SenderID, "nonce", mt.TxnSlot.Nonce, "currentSubPool", mt.currentSubPool)
			}

			toDel = append(toDel, mt)
			p.removeFromSubPool(mt, "remove-mined")
			return true
		})

		discarded += len(toDel)

		for _, mt := range toDel {
			p.discardLocked(mt, txpoolcfg.Mined)
		}
		toDel = toDel[:0]
	}

	if discarded > 0 {
		p.logger.Debug("Discarded transactions", "count", discarded)
	}

	return nil
}

// updateGasLimitMarker also returns the total for frame pricing. Invalid limits
// saturate as in FrameTransaction.GetGasLimit.
func (p *TxPool) updateGasLimitMarker(mt *metaTxn, blockGasLimit uint64) uint64 {
	limits, err := protocol.TransactionGasLimits(mt.TxnSlot.Txn, p.isAmsterdam())
	mt.subPool &^= NotTooMuchGas
	if err != nil {
		return math.MaxUint64
	}
	if limits.Execution <= blockGasLimit && limits.State <= blockGasLimit {
		mt.subPool |= NotTooMuchGas
	}
	return limits.Total()
}

// When EIP-8298 is active, the pool enforces EIP-3607 for ECDSA senders. Their
// code must be empty or a valid EIP-7702 delegation marker. For a nonempty code
// hash, the pool reads the sender's bytecode to check for the marker.
func (p *TxPool) senderCodeBlocksECDSATxns(view kvcache.CacheView, senderID uint64, hash accounts.CodeHash) (bool, error) {
	if hash.IsEmpty() || !p.isBogota() {
		return false, nil
	}
	addr := p.senders.senderID2Addr[senderID]
	code, err := view.GetCode(addr[:])
	if err != nil {
		return false, err
	}
	if len(code) == 0 {
		return false, fmt.Errorf("missing sender code %s at %x", hash, addr)
	}
	_, delegated := types.ParseDelegation(code)
	return !delegated, nil
}

func (p *TxPool) refreshSender(cacheView kvcache.CacheView, senderID uint64) error {
	nonce, balance, codeHash, err := p.senders.info(cacheView, senderID)
	if err != nil {
		return err
	}
	blocksECDSATxns, err := p.senderCodeBlocksECDSATxns(cacheView, senderID, codeHash)
	if err != nil {
		return err
	}
	p.onSenderStateChange(senderID, nonce, balance, codeHash, blocksECDSATxns, p.blockGasLimit.Load())
	return nil
}

// onSenderStateChange refreshes pool eligibility and ordering for one sender.
// Transactions using account nonces depend on earlier nonces and cumulative sender costs.
func (p *TxPool) onSenderStateChange(senderID uint64, senderNonce uint64, senderBalance uint256.Int, senderCodeHash accounts.CodeHash, blocksECDSATxns bool, blockGasLimit uint64) {
	sender := p.senders.senderID2Addr[senderID]
	delete(p.frameAccountsToRefresh, sender)
	// A frame awaiting restoration or revalidation cannot advance the account
	// nonce. Keep its chain queued and defer gap eviction until it is usable or removed.
	nonceChainBlocked := p.all.parkedFrame(senderID) != nil
	reserved := p.frameReservations[sender]
	if senderBalance.Gt(&reserved.cost) {
		senderBalance.Sub(&senderBalance, &reserved.cost)
	} else {
		senderBalance.Clear()
	}
	noGapsNonce := senderNonce
	cumulativeRequiredBalance := uint256.NewInt(0)
	minFeeCap := uint256.NewInt(0).SetAllOne()
	minBlobFeeCap := uint64(math.MaxUint64)
	minTip := uint64(math.MaxUint64)
	followsRemote := false
	senderHasCode := !senderCodeHash.IsEmpty()
	senderTxnKept := false
	var toDel []*metaTxn                       // can't delete items while iterate them
	var toDelReasons []txpoolcfg.DiscardReason // parallel reasons slice for toDel

	p.all.ascend(senderID, func(mt *metaTxn) bool {
		deleteAndContinueReasonLog := ""
		discardReason := txpoolcfg.NotSet
		switch {
		case blocksECDSATxns && mt.TxnSlot.TxType() != FrameTxnType:
			deleteAndContinueReasonLog = "ECDSA transactions require empty sender code or an EIP-7702 delegation"
			discardReason = txpoolcfg.InvalidSender
		case !nonceChainBlocked && senderHasCode && senderTxnKept:
			deleteAndContinueReasonLog = "delegated sender transaction limit"
			discardReason = txpoolcfg.DelegatedTxnLimit
		case senderNonce > mt.TxnSlot.Nonce:
			deleteAndContinueReasonLog = "low nonce"
			discardReason = txpoolcfg.NonceTooLow
		case !nonceChainBlocked && senderHasCode && mt.TxnSlot.Nonce != senderNonce:
			deleteAndContinueReasonLog = "delegated sender nonce gap"
			discardReason = txpoolcfg.DelegatedNonceGap
		case !nonceChainBlocked && p.cfg.MaxNonceGap > 0 && mt.TxnSlot.Nonce > noGapsNonce && mt.TxnSlot.Nonce-noGapsNonce > p.cfg.MaxNonceGap:
			deleteAndContinueReasonLog = "nonce gap too large"
			discardReason = txpoolcfg.NonceTooDistant
		case !nonceChainBlocked && mt.TxnSlot.Nonce != noGapsNonce && mt.TxnSlot.HasBlobs(): // Discard nonce-gapped blob txns
			deleteAndContinueReasonLog = "nonce-gapped blob txn"
			discardReason = txpoolcfg.BlobNonceGap
		}
		if deleteAndContinueReasonLog != "" {
			if mt.TxnSlot.Traced {
				p.logger.Info("TX TRACING: onSenderStateChange loop iteration remove", "idHash", fmt.Sprintf("%x", mt.TxnSlot.IDHash), "senderID", senderID, "senderNonce", senderNonce, "txn.nonce", mt.TxnSlot.Nonce, "currentSubPool", mt.currentSubPool, "reason", deleteAndContinueReasonLog)
			}
			p.removeFromSubPool(mt, deleteAndContinueReasonLog)
			toDel = append(toDel, mt)
			toDelReasons = append(toDelReasons, discardReason)
			return true
		}
		if senderHasCode {
			senderTxnKept = true
		}

		gasLimit := p.updateGasLimitMarker(mt, blockGasLimit)
		var feeCap *uint256.Int
		if frame, ok := mt.TxnSlot.Txn.(*types.FrameTransaction); ok {
			feeCap = frame.Fees.ExecutionFeeCap(gasLimit, frame.GetBlobGas(), uint256.NewInt(p.pendingBlobFee.Load()))
		} else {
			feeCap = mt.TxnSlot.GetFeeCap()
		}

		if minFeeCap.Gt(feeCap) {
			*minFeeCap = *feeCap
		}
		mt.minFeeCap = *minFeeCap
		minBlobFeeCap = blobFeeCap(mt.TxnSlot, minBlobFeeCap)
		mt.minBlobFeeCap = minBlobFeeCap
		if mt.TxnSlot.GetTipCap().IsUint64() {
			minTip = min(minTip, mt.TxnSlot.GetTipCap().Uint64())
		}
		mt.minTip = minTip
		mt.followsRemote = followsRemote
		followsRemote = followsRemote || mt.subPool&IsLocal == 0

		mt.nonceDistance = 0
		if mt.TxnSlot.Nonce > senderNonce { // no uint underflow
			mt.nonceDistance = mt.TxnSlot.Nonce - senderNonce
		}

		needBalance := requiredBalance(mt.TxnSlot)

		// NoNonceGaps requires every account nonce from the sender's current nonce
		// through this transaction's nonce to be present.
		mt.subPool &^= NoNonceGaps
		if noGapsNonce == mt.TxnSlot.Nonce {
			// Parking blocks selection and successors, but keeps the frame's own
			// nonce readiness for eviction ordering.
			if !nonceChainBlocked || (mt.currentSubPool == 0 && mt.TxnSlot.TxType() == FrameTxnType) {
				mt.subPool |= NoNonceGaps
			}
			noGapsNonce++
		}

		// Compare ordinary costs in account-nonce order with the unreserved balance.
		// Frame fees are already reserved against the payer, which may differ from the sender.
		mt.subPool &^= EnoughBalance
		mt.cumulativeBalanceDistance = math.MaxUint64
		if mt.TxnSlot.Nonce >= senderNonce {
			cumulativeRequiredBalance = cumulativeRequiredBalance.Add(cumulativeRequiredBalance, needBalance) // already deleted all transactions with nonce < sender.nonce
			if senderBalance.Gt(cumulativeRequiredBalance) || senderBalance.Eq(cumulativeRequiredBalance) {
				mt.subPool |= EnoughBalance
			} else if cumulativeRequiredBalance.IsUint64() && senderBalance.IsUint64() {
				mt.cumulativeBalanceDistance = cumulativeRequiredBalance.Uint64() - senderBalance.Uint64()
			}
		}

		if mt.TxnSlot.Traced {
			p.logger.Info("TX TRACING: onSenderStateChange loop iteration update", "idHash", fmt.Sprintf("%x", mt.TxnSlot.IDHash), "senderId", mt.TxnSlot.SenderID, "nonce", mt.TxnSlot.Nonce, "subPool", mt.currentSubPool)
		}

		// Some fields of mt might have changed, need to fix the invariants in the subpool best and worst queues
		p.updateInSubPool(mt)
		return true
	})

	for i, mt := range toDel {
		p.discardLocked(mt, toDelReasons[i])
	}

	p.logger.Trace("[txpool] onSenderStateChange", "sender", senderID, "count", p.all.count(senderID), "pending", p.pending.Len(), "baseFee", p.baseFee.Len(), "queued", p.queued.Len())
}

func (p *TxPool) notifyPendingTxns(announcements Announcements) {
	if announcements.Len() == 0 {
		return
	}
	select {
	case p.newPendingTxns <- announcements.Copy():
	default:
	}
}

func announceFirstPending(announcements *Announcements, mt *metaTxn) {
	if mt.announced {
		return
	}
	mt.announced = true
	announcements.Append(mt.TxnSlot.TxType(), mt.TxnSlot.Size, mt.TxnSlot.IDHash[:])
}

// promote reasserts the sub-pool invariants and adds to announcements each txn that enters pending
// for the first time.
func (p *TxPool) promote(cacheView kvcache.CacheView, pendingBaseFee uint64, pendingBlobFee uint64, announcements *Announcements) error {
	for {
		if err := p.refreshFrameAccounts(cacheView); err != nil {
			return err
		}
		p.promoteSubPools(pendingBaseFee, pendingBlobFee, announcements)
		// Eviction can release payer funds or break a sender's nonce chain.
		// Refresh affected accounts before finishing promotion.
		if len(p.frameAccountsToRefresh) == 0 {
			p.pending.EnforceBestInvariants()
			return nil
		}
	}
}

// coversPendingFees reports whether a txn, and every txn before it in its sender's nonce chain, pays the pending
// block's base fee and blob fee. The txn's own blob fee cap is checked too, as the chain minimum is only set once
// onSenderStateChange has seen the txn.
func coversPendingFees(mt *metaTxn, frameGasLimit, pendingBaseFee, pendingBlobFee uint64) bool {
	if frame, ok := mt.TxnSlot.Txn.(*types.FrameTransaction); ok {
		if _, _, err := frame.Fees.RequiredCost(frameGasLimit, frame.GetBlobGas(), uint256.NewInt(pendingBaseFee), uint256.NewInt(pendingBlobFee)); err != nil {
			return false
		}
	}
	return mt.minFeeCap.CmpUint64(pendingBaseFee) >= 0 && mt.minBlobFeeCap >= pendingBlobFee &&
		(!mt.TxnSlot.HasBlobs() || mt.TxnSlot.GetBlobFeeCap().CmpUint64(pendingBlobFee) >= 0)
}

func (p *TxPool) promoteSubPools(pendingBaseFee uint64, pendingBlobFee uint64, announcements *Announcements) {
	coversFees := func(mt *metaTxn) bool {
		return coversPendingFees(mt, mt.TxnSlot.GetGas(), pendingBaseFee, pendingBlobFee)
	}
	// Demote worst transactions that do not qualify for pending sub pool anymore, to other sub pools, or discard
	for worst := p.pending.Worst(); p.pending.Len() > 0 && (worst.subPool < BaseFeePoolBits || !coversFees(worst)); worst = p.pending.Worst() {
		tx := p.pending.PopWorst()
		if worst.subPool >= BaseFeePoolBits {
			p.baseFee.Add(tx, "demote-pending", p.logger)
		} else {
			p.queued.Add(tx, "demote-pending", p.logger)
		}
	}

	// Promote best transactions from base fee pool to pending pool while they qualify. The pool is ordered by fee cap,
	// so a txn that waits only for the blob fee, its own or that of a blob txn before it in its sender's nonce chain,
	// is set aside rather than holding back the txns after it.
	var blobFeeBlocked []*metaTxn
	for best := p.baseFee.Best(); p.baseFee.Len() > 0 && best.subPool >= BaseFeePoolBits && best.minFeeCap.CmpUint64(pendingBaseFee) >= 0; best = p.baseFee.Best() {
		tx := p.baseFee.PopBest()
		if !coversFees(tx) {
			blobFeeBlocked = append(blobFeeBlocked, tx)
			continue
		}
		announceFirstPending(announcements, tx)
		p.pending.Add(tx, p.logger)
	}
	for _, tx := range blobFeeBlocked {
		p.baseFee.Add(tx, "blob-fee", p.logger)
	}

	// Demote worst transactions that do not qualify for base fee pool anymore, to queued sub pool, or discard
	for worst := p.baseFee.Worst(); p.baseFee.Len() > 0 && worst.subPool < BaseFeePoolBits; worst = p.baseFee.Worst() {
		tx := p.baseFee.PopWorst()
		p.queued.Add(tx, "demote-base", p.logger)
	}

	// Promote best transactions from the queued pool to either pending or base fee pool, while they qualify
	for best := p.queued.Best(); p.queued.Len() > 0 && best.subPool >= BaseFeePoolBits; best = p.queued.Best() {
		tx := p.queued.PopBest()
		if coversFees(best) {
			announceFirstPending(announcements, tx)
			p.pending.Add(tx, p.logger)
		} else {
			p.baseFee.Add(tx, "promote-queued", p.logger)
		}
	}

	// Discard worst transactions from the queued sub pool if they do not qualify
	// <FUNCTIONALITY REMOVED>

	// Discard worst transactions from pending pool until it is within capacity limit
	for p.pending.Len() > p.pending.limit {
		tx := p.pending.PopWorst()
		p.discardLocked(tx, txpoolcfg.PendingPoolOverflow)
	}

	// Discard worst transactions from pending sub pool until it is within capacity limits
	for p.baseFee.Len() > p.baseFee.limit {
		tx := p.baseFee.PopWorst()
		p.discardLocked(tx, txpoolcfg.BaseFeePoolOverflow)
	}

	// A parked frame temporarily blocks its account-nonce chain. Count that chain
	// against total capacity rather than evicting it at the queued limit.
	var blocked []*metaTxn
	if len(p.all.senderIDFrameTxn) > 0 && p.queued.Len() > p.queued.limit {
		for _, tx := range p.queued.best.ms {
			if p.all.parkedFrame(tx.TxnSlot.SenderID) != nil {
				blocked = append(blocked, tx)
			}
		}
		for _, tx := range blocked {
			p.queued.Remove(tx, "frame validation pending", p.logger)
		}
	}
	for p.queued.Len() > p.queued.limit {
		tx := p.queued.PopWorst()
		p.discardLocked(tx, txpoolcfg.QueuedPoolOverflow)
	}
	for _, tx := range blocked {
		p.queued.Add(tx, "frame validation pending", p.logger)
	}
	p.enforceTotalCapacity(pendingBaseFee)
}

// Run - does:
// send pending byHash to p2p:
//   - new byHash
//   - the best pending and base-fee byHash to recently connected peers
//   - all local pooled byHash to random peers periodically
//
// promote/demote transactions
// reorgs
func (p *TxPool) Run(ctx context.Context) error {
	defer p.logger.Info("[txpool] stopped")
	defer p.poolDB.Close()
	p.p2pFetcher.ConnectCore()
	p.p2pFetcher.ConnectSentries()
	defer p.p2pFetcher.Wait()

	syncToNewPeersEvery := time.NewTicker(p.cfg.SyncToNewPeersEvery)
	defer syncToNewPeersEvery.Stop()
	processRemoteTxnsEvery := time.NewTicker(p.cfg.ProcessRemoteTxnsEvery)
	defer processRemoteTxnsEvery.Stop()
	commitEvery := time.NewTicker(p.cfg.CommitEvery)
	defer commitEvery.Stop()
	logEvery := time.NewTicker(p.cfg.LogEvery)
	defer logEvery.Stop()

	// Dormancy sweep: use a one-shot timer (not a ticker) so the interval can be adjusted
	// dynamically after each sweep based on pool pressure and back-off.
	sweepBackoff := 1.0
	initialSweepInterval := p.nextDormancySweepInterval(&sweepBackoff, 0, 0)
	sweepBackoff = 1.0 // reset after the dry-run call above
	dormancySweep := time.NewTimer(initialSweepInterval)
	defer dormancySweep.Stop()

	if err := p.start(ctx); err != nil {
		if !errors.Is(err, context.Canceled) {
			p.logger.Error("[txpool] Failed to start", "err", err)
		}
		return err
	}
	frameCtx, cancelFrames := context.WithCancel(ctx)
	var frames sync.WaitGroup
	frames.Go(func() { p.runRemoteFrames(frameCtx) })
	defer func() {
		cancelFrames()
		frames.Wait()
	}()

	for {
		select {
		case <-ctx.Done():
			frames.Wait()
			err := ctx.Err()
			_, flushErr := p.flush(context.Background()) // need background ctx since the other one is cancelled
			if flushErr != nil {
				err = fmt.Errorf("%w: %w", flushErr, err)
			}
			return err
		case <-logEvery.C:
			p.logStats()
		case <-processRemoteTxnsEvery.C:
			if !p.Started() {
				continue
			}

			if err := p.processRemoteTxns(ctx); err != nil {
				if grpcutil.IsRetryLater(err) || grpcutil.IsEndOfStream(err) {
					time.Sleep(3 * time.Second)
					continue
				}

				p.logger.Error("[txpool] process batch remote txns", "err", err)
			}
		case <-commitEvery.C:
			if p.poolDB != nil && p.Started() {
				t := time.Now()
				written, err := p.flush(ctx)
				if err != nil {
					p.logger.Error("[txpool] flush is local history", "err", err)
					continue
				}
				writeToDBBytesCounter.SetUint64(written)
				p.logger.Debug("[txpool] Commit", "written_kb", written/1024, "in", time.Since(t))
			}
		case <-dormancySweep.C:
			if p.Started() {
				evicted, queuedLen := p.sweepDormantQueued(ctx, p.lastSeenBlock.Load(), p.logger)
				next := p.nextDormancySweepInterval(&sweepBackoff, evicted, queuedLen)
				dormancySweep.Reset(next)
			} else {
				dormancySweep.Reset(30 * time.Second)
			}
		case announcements := <-p.newPendingTxns:
			go func() {
				for range 16 { // drain more events from channel, then merge and dedup them
					select {
					case a := <-p.newPendingTxns:
						announcements.AppendOther(a)
						continue
					default:
					}
					break
				}
				if announcements.Len() == 0 {
					return
				}
				defer propagateNewTxnsTimer.ObserveDuration(time.Now())

				announcements = announcements.DedupCopy()

				p.builderNotifyNewTxns()

				if p.cfg.NoGossip {
					// drain newTxns for emptying newTxn channel
					// newTxn channel will be filled only with local transactions
					// early return to avoid outbound transaction propagation
					p.logger.Debug("[txpool] txn gossip disabled", "state", "drain new transactions")
					return
				}

				var localTxnTypes []byte
				var localTxnSizes []uint32
				var localTxnHashes Hashes
				var localTxnRlps [][]byte
				var remoteTxnTypes []byte
				var remoteTxnSizes []uint32
				var remoteTxnHashes Hashes
				var remoteTxnRlps [][]byte
				var broadcastHashes Hashes
				slotsRlp := make([][]byte, 0, announcements.Len())

				if err := p.poolDB.View(ctx, func(tx kv.Tx) error {
					for i := 0; i < announcements.Len(); i++ {
						t, size, hash := announcements.At(i)
						slotRlp, err := p.GetRlp(tx, hash)
						if err != nil {
							return err
						}
						if len(slotRlp) == 0 {
							continue
						}
						wrappedSize := len(slotRlp)
						slotRlp, err2 := types.UnwrapTxPlayloadRlp(slotRlp)
						if err2 != nil {
							continue
						}

						hasBlobs := t == BlobTxnType || len(slotRlp) != wrappedSize

						// Empty rlp can happen if a transaction we want to broadcast has just been mined, for example
						slotsRlp = append(slotsRlp, slotRlp)
						if p.IsLocal(hash) {
							localTxnTypes = append(localTxnTypes, t)
							localTxnSizes = append(localTxnSizes, size)
							localTxnHashes = append(localTxnHashes, hash...)

							// "Nodes MUST NOT automatically broadcast blob transactions to their peers" - EIP-4844
							if !hasBlobs {
								localTxnRlps = append(localTxnRlps, slotRlp)
								broadcastHashes = append(broadcastHashes, hash...)
							}
						} else {
							remoteTxnTypes = append(remoteTxnTypes, t)
							remoteTxnSizes = append(remoteTxnSizes, size)
							remoteTxnHashes = append(remoteTxnHashes, hash...)

							// "Nodes MUST NOT automatically broadcast blob transactions to their peers" - EIP-4844
							if !hasBlobs && len(slotRlp) < txMaxBroadcastSize {
								remoteTxnRlps = append(remoteTxnRlps, slotRlp)
							}
						}
					}
					return nil
				}); err != nil {
					p.logger.Error("[txpool] collect info to propagate", "err", err)
					return
				}
				if p.newSlotsStreams != nil {
					p.newSlotsStreams.Broadcast(&txpoolproto.OnAddReply{RplTxs: slotsRlp}, p.logger)
				}

				// broadcast local transactions
				const localTxnsBroadcastMaxPeers uint64 = 10
				txnSentTo := p.p2pSender.BroadcastPooledTxns(localTxnRlps, localTxnsBroadcastMaxPeers)
				for i, peer := range txnSentTo {
					p.logger.Trace("Local txn broadcast", "txHash", hex.EncodeToString(broadcastHashes.At(i)), "toPeer", peer)
				}
				hashSentTo := p.p2pSender.AnnouncePooledTxns(localTxnTypes, localTxnSizes, localTxnHashes, localTxnsBroadcastMaxPeers*2)
				for i := 0; i < localTxnHashes.Len(); i++ {
					hash := localTxnHashes.At(i)
					p.logger.Trace("Local txn announced", "txHash", hex.EncodeToString(hash), "toPeer", hashSentTo[i], "baseFee", p.pendingBaseFee.Load())
				}

				// broadcast remote transactions
				const remoteTxnsBroadcastMaxPeers uint64 = 3
				p.p2pSender.BroadcastPooledTxns(remoteTxnRlps, remoteTxnsBroadcastMaxPeers)
				p.p2pSender.AnnouncePooledTxns(remoteTxnTypes, remoteTxnSizes, remoteTxnHashes, remoteTxnsBroadcastMaxPeers*2)
			}()
		case <-syncToNewPeersEvery.C: // new peer
			p.syncNewPeers()
		}
	}
}

// syncNewPeers announces pooled txns to the peers connected since the last call. While the state view is stale,
// it keeps the peers for the next call.
func (p *TxPool) syncNewPeers() {
	if p.recentlyConnectedPeers.Len() == 0 {
		return
	}
	t := time.Now()
	newPeers, types, sizes, hashes := p.takeNewPeers()
	if len(newPeers) == 0 {
		return
	}
	go p.p2pSender.PropagatePooledTxnsToPeersList(distinctPeerIDs(newPeers), types, sizes, hashes)
	propagateToNewPeerTimer.ObserveDuration(t)
}

// takeNewPeers takes the waiting peers and their announcements under the pool lock that marks the state view stale,
// so the peers taken get a usable state view and a peer listed after the state view turns stale keeps waiting.
func (p *TxPool) takeNewPeers() (peers map[fetchPeer]struct{}, types []byte, sizes []uint32, hashes []byte) {
	p.lock.Lock()
	defer p.lock.Unlock()
	types, sizes, hashes, ok := p.announcementsForNewPeersLocked()
	if !ok {
		return nil, nil, nil, nil
	}
	return p.recentlyConnectedPeers.Take(), types, sizes, hashes
}

func (p *TxPool) flushNoFsync(ctx context.Context) (written uint64, err error) {
	p.lock.Lock()
	defer p.lock.Unlock()
	// Hold the pool lock through commit so other pool operations see the cleared encodings
	// only after the write transaction ends. A snapshot opened before commit still sees
	// the older database view after its reader takes the pool lock.
	if err := p.poolDB.UpdateNosync(ctx, func(tx kv.RwTx) error {
		err = p.flushLocked(tx)
		if err != nil {
			return err
		}
		written, _, err = tx.(*mdbx.MdbxTx).SpaceDirty()
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return 0, err
	}
	return written, nil
}

func (p *TxPool) flush(ctx context.Context) (written uint64, err error) {
	defer writeToDBTimer.ObserveDuration(time.Now())
	// 1. get global lock on txpool and flush it to db, without fsync (to release lock asap)
	// 2. then fsync db without txpool lock
	written, err = p.flushNoFsync(ctx)
	if err != nil {
		return 0, err
	}

	// fsync. increase state version - just to make RwTx non-empty (mdbx skips empty RwTx)
	if err := p.poolDB.Update(ctx, func(tx kv.RwTx) error {
		v, err := tx.GetOne(kv.PoolInfo, PoolStateVersion)
		if err != nil {
			return err
		}
		var version uint64
		if len(v) == 8 {
			version = binary.BigEndian.Uint64(v)
		}
		version++
		return tx.Put(kv.PoolInfo, PoolStateVersion, hexutil.EncodeTs(version))
	}); err != nil {
		return 0, err
	}
	return written, nil
}

func (p *TxPool) flushLocked(tx kv.RwTx) (err error) {
	for i, mt := range p.deletedTxns {
		if mt == nil {
			continue
		}
		id := mt.TxnSlot.SenderID
		idHash := mt.TxnSlot.IDHash[:]
		if !p.all.hasTxns(id) {
			delete(p.senderLastActivity, id)
			addr, ok := p.senders.senderID2Addr[id]
			if ok {
				delete(p.senders.senderID2Addr, id)
				delete(p.senders.senderIDs, addr)
			}
		}
		//fmt.Printf("del:%d,%d,%d\n", mt.TxnSlot.senderID, mt.TxnSlot.nonce, mt.TxnSlot.tip)
		has, err := tx.Has(kv.PoolTransaction, idHash)
		if err != nil {
			return err
		}
		if has {
			if err := tx.Delete(kv.PoolTransaction, idHash); err != nil {
				return err
			}
		}
		p.deletedTxns[i] = nil // for gc
	}

	txHashes := p.isLocalLRU.Keys()
	encID := make([]byte, 8)
	if err := tx.ClearTable(kv.RecentLocalTransaction); err != nil {
		return err
	}
	for i, txHash := range txHashes {
		binary.BigEndian.PutUint64(encID, uint64(i))
		if err := tx.Append(kv.RecentLocalTransaction, encID, []byte(txHash)); err != nil {
			return err
		}
	}

	v := make([]byte, 0, 1024)
	for txHash, metaTx := range p.byHash {
		if metaTx.TxnSlot.Rlp == nil {
			continue
		}
		addr, ok := p.senders.senderID2Addr[metaTx.TxnSlot.SenderID]
		if !ok {
			p.logger.Warn("[txpool] flush: sender address not found by ID", "senderID", metaTx.TxnSlot.SenderID)
			continue
		}

		has, err := tx.Has(kv.PoolTransaction, []byte(txHash))
		if err != nil {
			return err
		}
		if !has {
			v = common.EnsureEnoughSize(v, 20+len(metaTx.TxnSlot.Rlp))
			copy(v[:20], addr[:])
			copy(v[20:], metaTx.TxnSlot.Rlp)
			if err := tx.Put(kv.PoolTransaction, []byte(txHash), v); err != nil {
				return err
			}
		}
		// Blobs alias Rlp, so keeping it costs no memory and lets a mined blob txn return on unwind.
		if !metaTx.TxnSlot.HasBlobs() {
			metaTx.TxnSlot.Rlp = nil
		}
	}

	if err := PutLastSeenBlock(tx, p.lastSeenBlock.Load(), encID); err != nil {
		return err
	}

	// clean - in-memory data structure as later as possible - because if during this txn will happen error,
	// DB will stay consistent but some in-memory structures may be already cleaned, and retry will not work
	// failed write transaction must not create side-effects
	p.deletedTxns = p.deletedTxns[:0]
	return nil
}

func (p *TxPool) fromDB(ctx context.Context) error {
	var frames frameRevalidationBatch
	for {
		if err := p.waitForStateRecovery(ctx); err != nil {
			return err
		}
		// Recovery also needs database readers. If the view goes stale after the
		// wait, release this reader before retrying; simulation opens its own reads.
		err := p.poolDB.View(ctx, func(tx kv.Tx) error {
			return p.withLockedState(ctx, nil, func(cacheView kvcache.CacheView) error {
				var err error
				frames, err = p.fromDBLocked(tx, cacheView)
				return err
			})
		})
		if errors.Is(err, errStateViewStale) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	// Each restored frame gets its own initial budget. Retryable failures leave
	// the indexed entry parked for the next block update.
	for _, mt := range frames.parked {
		if err := p.revalidateFrames(ctx, []*metaTxn{mt}, frames.generation, frames.blockHash); err != nil {
			return err
		}
	}
	return nil
}

func (p *TxPool) fromDBLocked(tx kv.Tx, cacheView kvcache.CacheView) (frameRevalidationBatch, error) {
	it, err := tx.Range(kv.RecentLocalTransaction, nil, nil, order.Asc, kv.Unlim)
	if err != nil {
		return frameRevalidationBatch{}, err
	}
	for it.HasNext() {
		_, v, err := it.Next()
		if err != nil {
			return frameRevalidationBatch{}, err
		}
		p.isLocalLRU.Add(string(v), struct{}{})
	}

	var restored TxnSlots
	parseCtx := NewTxnParseContext(p.chainID)
	parseCtx.WithSender(false)

	it, err = tx.Range(kv.PoolTransaction, nil, nil, order.Asc, kv.Unlim)
	if err != nil {
		return frameRevalidationBatch{}, err
	}
	for it.HasNext() {
		key, v, err := it.Next()
		if err != nil {
			return frameRevalidationBatch{}, err
		}
		addr, txnRlp := *(*[20]byte)(v[:20]), bytes.Clone(v[20:])
		txn := &TxnSlot{}

		// TODO(eip-4844) ensure wrappedWithBlobs when transactions are saved to the DB
		_, err = parseCtx.ParseTransaction(txnRlp, 0, txn, nil, false /* hasEnvelope */, true /*wrappedWithBlobs*/, nil)
		if err != nil {
			var hash [32]byte
			copy(hash[:], key)
			p.deletedTxns = append(p.deletedTxns, newMetaTxn(&TxnSlot{IDHash: hash}, false, 0))
			p.logger.Warn("[txpool] discarding undecodable stored transaction", "hash", fmt.Sprintf("%x", key), "err", err)
			continue
		}
		if !txn.HasBlobs() {
			txn.Rlp = nil // means that we don't need store it in db anymore
		} else if cached := p.minedBlobTxnsByHash[string(txn.IDHash[:])]; cached != nil && len(cached.TxnSlot.BlobBundles) == 0 {
			// Mining can precede startup restoration. Preserve the sidecar before
			// nonce validation discards the persisted row.
			cached.TxnSlot = txn
		}
		restored.Append(txn, addr[:], false)
	}

	immediate, frames := p.splitRestoredTxns(restored)
	parked := p.restoreFramesLocked(p.lastSeenBlock.Load(), frames)
	txns := make([]txnAdmission, 0, len(immediate.Txns))
	cells := make(blobCells)
	view := admissionView{state: cacheView}
	for i, txn := range immediate.Txns {
		addr := immediate.Senders.AddressAt(i)
		isLocalTx := immediate.IsLocal[i]
		txn.SenderID, txn.Traced = p.senders.getOrCreateID(addr, p.logger)

		a := txnAdmission{txn: txn, local: isLocalTx}
		reason, err := p.validateOrdinaryTxn(&a, &view, false)
		if err != nil {
			return frameRevalidationBatch{}, err
		}
		if reason == txpoolcfg.Success && txn.TxType() == BlobTxnType {
			reason = p.validateBlobSidecar(txn, cells)
		}
		if reason != txpoolcfg.Success {
			// The flush-time delete needs only the hash and the sender; dropping the body frees blobs now.
			p.deletedTxns = append(p.deletedTxns, newMetaTxn(&TxnSlot{IDHash: txn.IDHash, SenderID: txn.SenderID}, false, 0))
			continue
		}
		p.recoverAuthorizations(txn)
		txns = append(txns, a)
	}

	if _, err := p.addTxns(cacheView, &admissionBatch{txns: txns, cellsByHash: cells}, true); err != nil {
		return frameRevalidationBatch{}, err
	}
	// The announcements of restored txns are dropped, so let promote announce each one when it next enters pending.
	for _, a := range txns {
		if mt := p.byHash[string(a.txn.IDHash[:])]; mt != nil {
			mt.announced = false
		}
	}

	// Restore persisted dormancy state. On the first run after this feature was introduced
	// the table is empty, so persistedActivity will be empty and all senders fall through
	// to the cold-start block below.
	if persistedActivity, err := LoadSenderLastActivity(tx); err != nil {
		p.logger.Warn("[txpool] failed to load sender last activity from db, using cold-start fallback", "err", err)
	} else {
		p.senderLastActivity = persistedActivity
	}

	// Cold-start fallback: for any queued or parked sender not found in the persisted map, assign
	// the current block as the baseline so they receive a full grace period. This covers
	// the first run after feature introduction and senders added after the last sweep.
	coldStartBlock := p.lastSeenBlock.Load()
	p.all.ascendAll(func(mt *metaTxn) bool {
		if mt.currentSubPool == QueuedSubPool || mt.currentSubPool == 0 {
			senderID := mt.TxnSlot.SenderID
			if _, ok := p.senderLastActivity[senderID]; !ok {
				p.senderLastActivity[senderID] = coldStartBlock
			}
		}
		return true
	})

	return frameRevalidationBatch{
		generation: p.stateGeneration,
		blockHash:  p.stateBlockHash,
		parked:     parked,
	}, nil
}

// nolint
func (p *TxPool) printDebug(prefix string) {
	fmt.Printf("%s.pool.byHash\n", prefix)
	for _, j := range p.byHash {
		fmt.Printf("\tsenderID=%d, nonce=%d, tip=%s\n", j.TxnSlot.SenderID, j.TxnSlot.Nonce, j.TxnSlot.GetTipCap())
	}
	fmt.Printf("%s.pool.queues.len: %d,%d,%d\n", prefix, p.pending.Len(), p.baseFee.Len(), p.queued.Len())
	for _, mt := range p.pending.best.ms {
		mt.TxnSlot.PrintDebug(fmt.Sprintf("%s.pending: %b,%d,%d,%s", prefix, mt.subPool, mt.TxnSlot.SenderID, mt.TxnSlot.Nonce, mt.TxnSlot.GetTipCap()))
	}
	for _, mt := range p.baseFee.best.ms {
		mt.TxnSlot.PrintDebug(fmt.Sprintf("%s.baseFee : %b,%d,%d,%s", prefix, mt.subPool, mt.TxnSlot.SenderID, mt.TxnSlot.Nonce, mt.TxnSlot.GetTipCap()))
	}
	for _, mt := range p.queued.best.ms {
		mt.TxnSlot.PrintDebug(fmt.Sprintf("%s.queued : %b,%d,%d,%s", prefix, mt.subPool, mt.TxnSlot.SenderID, mt.TxnSlot.Nonce, mt.TxnSlot.GetTipCap()))
	}
}

func (p *TxPool) logStats() {
	if !p.Started() {
		return
	}

	p.lock.Lock()
	defer p.lock.Unlock()

	ctx := []any{
		"pending", p.pending.Len(),
		"baseFee", p.baseFee.Len(),
		"queued", p.queued.Len(),
	}
	cacheKeys := p._stateCache.Len()
	if cacheKeys > 0 {
		ctx = append(ctx, "cache_keys", cacheKeys)
	}
	p.logger.Info("[txpool] stat", ctx...)
	p.publishDepthMetrics()
}

// deprecatedForEach gives the callback an owned encoding outside the pool lock.
//
// Deprecated: replace the full-pool snapshot with a streaming API.
func (p *TxPool) deprecatedForEach(f func(rlp []byte, sender common.Address, t SubPoolType), tx kv.Tx) {
	type entry struct {
		slot    *TxnSlot
		rlp     []byte
		sender  common.Address
		subPool SubPoolType
	}

	p.lock.Lock()
	entries := make([]entry, 0, len(p.byHash))
	p.all.ascendAll(func(mt *metaTxn) bool {
		if sender, found := p.senders.senderID2Addr[mt.TxnSlot.SenderID]; found {
			subPool := mt.currentSubPool
			if subPool == 0 && mt.TxnSlot.TxType() == FrameTxnType {
				// Parked frames appear as queued in RPC, but stay outside the
				// scheduling sub-pools until validation succeeds.
				subPool = QueuedSubPool
			}
			entries = append(entries, entry{mt.TxnSlot, mt.TxnSlot.Rlp, sender, subPool})
		}

		return true
	})

	p.lock.Unlock()

	for _, e := range entries {
		slotRlp, err := readTxnRlp(tx, e.slot.IDHash[:], e.slot, e.rlp)
		if err != nil {
			p.logger.Warn("[txpool] foreach: read transaction", "hash", common.Hash(e.slot.IDHash), "err", err)
			continue
		}
		if slotRlp == nil {
			p.logger.Warn("[txpool] foreach: transaction encoding unavailable", "hash", common.Hash(e.slot.IDHash))
			continue
		}

		f(slotRlp, e.sender, e.subPool)
	}
}
