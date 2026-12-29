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

package engine_block_downloader

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/lru"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type Status int

const (
	Idle Status = iota
	Syncing
	Synced
)

type BadHeaderEntry struct {
	ancestor      ValidAncestor
	ValidationErr string
	parentHash    common.Hash
}

// ValidAncestor keeps the evidence for a rejected block's latest valid ancestor.
// The header determines the Engine API encoding of a confirmed hash. Proof of work
// uses zero and proof of stake uses the ancestor's own hash. The zero value means unknown.
type ValidAncestor struct {
	hash    common.Hash
	encoded bool

	// BadAncestorHash links this block to a known rejected ancestor. The link
	// can span several blocks that have no entry in the bad-block cache.
	BadAncestorHash common.Hash
}

func encodedAncestor(hash *common.Hash) ValidAncestor {
	return ValidAncestor{hash: common.Deref(hash), encoded: hash != nil}
}

func (a ValidAncestor) latestValidHash() *common.Hash {
	if a.encoded {
		return new(a.hash)
	}
	return nil
}

// EngineBlockDownloader is responsible to download blocks in reverse, and then insert them in the database.
type EngineBlockDownloader struct {
	backgroundCtx context.Context
	status        atomic.Value // current Status of the downloading process, aka: is it doing anything
	blockReader   dbservices.FullBlockReader
	db            kv.RoDB
	chainRW       chainreader.ChainReaderWriterEth1
	syncCfg       ethconfig.Sync
	lock          sync.Mutex
	logger        log.Logger
	bbd           *p2p.BackwardBlockDownloader
	badHeaders    *lru.Cache[common.Hash, BadHeaderEntry]
}

func NewEngineBlockDownloader(
	ctx context.Context,
	logger log.Logger,
	executionClient execmodule.ExecutionModule,
	blockReader dbservices.FullBlockReader,
	db kv.RoDB,
	config *chain.Config,
	syncCfg ethconfig.Sync,
	bbd *p2p.BackwardBlockDownloader,
) *EngineBlockDownloader {
	var s atomic.Value
	s.Store(Idle)
	// the block downloader has fcuTimeout=0 to avoid having to deal with async fcu
	chainRW := chainreader.NewChainReaderEth1(config, executionClient, 0 /* fcuTimeout */)
	return &EngineBlockDownloader{
		backgroundCtx: ctx,
		db:            db,
		status:        s,
		syncCfg:       syncCfg,
		logger:        logger,
		blockReader:   blockReader,
		chainRW:       chainRW,
		bbd:           bbd,
		badHeaders:    lru.NewCache[common.Hash, BadHeaderEntry](execmodule.BadHeaderCacheSize),
	}
}

func (e *EngineBlockDownloader) ReportBadHeader(badHeader common.Hash, latestValidHash *common.Hash, validationErr string) {
	e.ReportBadHeaderWithParent(badHeader, common.Hash{}, encodedAncestor(latestValidHash), validationErr)
}

// ReportBadHeaderWithParent keeps the parent for forkchoice after the rejected header
// is removed. Incomplete reports preserve a confirmed ancestor and its Engine API
// value if a previous lookup already resolved it.
func (e *EngineBlockDownloader) ReportBadHeaderWithParent(badHeader, parent common.Hash, ancestor ValidAncestor, validationErr string) *common.Hash {
	e.lock.Lock()
	defer e.lock.Unlock()
	return e.reportBadHeaderLocked(badHeader, parent, ancestor, validationErr).latestValidHash()
}

func (e *EngineBlockDownloader) reportBadHeaderLocked(badHeader, parent common.Hash, ancestor ValidAncestor, validationErr string) ValidAncestor {
	entry, _ := e.badHeaders.Peek(badHeader)
	entry.ValidationErr = validationErr
	entry.parentHash = cmp.Or(parent, entry.parentHash)
	entry.ancestor.BadAncestorHash = cmp.Or(ancestor.BadAncestorHash, entry.ancestor.BadAncestorHash)
	if ancestor.encoded || (!entry.ancestor.encoded && ancestor.hash != (common.Hash{})) {
		entry.ancestor.hash = ancestor.hash
		entry.ancestor.encoded = ancestor.encoded
	}
	e.badHeaders.Add(badHeader, entry)
	return entry.ancestor
}

func (e *EngineBlockDownloader) BadHeader(hash common.Hash) (BadHeaderEntry, bool) {
	return e.badHeaders.Get(hash)
}

// ValidAncestorForBadPayload looks for an encoded hash in the bad-block cache
// before asking execution to encode a confirmed hash or check a parent.
func (e *EngineBlockDownloader) ValidAncestorForBadPayload(ctx context.Context, start BadHeaderEntry, parent common.Hash) (ValidAncestor, error) {
	start.parentHash = cmp.Or(start.parentHash, parent)
	pending := []BadHeaderEntry{start}
	seen := make(map[common.Hash]bool)
	var confirmed common.Hash
	parentsToCheck := make([]common.Hash, 0, 1)
	// The initial entry can be outside the cache. Bound the walk even if other
	// requests replace entries while it runs.
	for checked := 0; len(pending) > 0 && checked <= execmodule.BadHeaderCacheSize; checked++ {
		last := len(pending) - 1
		entry := pending[last]
		pending = pending[:last]
		if entry.ancestor.encoded {
			return entry.ancestor, nil
		}
		if entry.ancestor.hash != (common.Hash{}) {
			confirmed = entry.ancestor.hash
		}
		// A known bad ancestor proves the direct parent is also invalid. Either cache
		// entry can learn the answer. Only a parent without that proof needs a validity check.
		for _, hash := range [...]common.Hash{entry.parentHash, entry.ancestor.BadAncestorHash} {
			if hash == (common.Hash{}) || seen[hash] {
				continue
			}
			seen[hash] = true
			if next, bad := e.BadHeader(hash); bad {
				pending = append(pending, next)
			} else if entry.ancestor.BadAncestorHash == (common.Hash{}) {
				parentsToCheck = append(parentsToCheck, hash)
			}
		}
	}
	if confirmed != (common.Hash{}) {
		return e.ResolveValidAncestor(ctx, confirmed)
	}
	for _, hash := range parentsToCheck {
		valid, err := e.chainRW.IsKnownValid(ctx, hash)
		if err != nil {
			return ValidAncestor{}, err
		}
		if valid {
			return e.ResolveValidAncestor(ctx, hash)
		}
	}
	return ValidAncestor{}, nil
}

// ResolveValidAncestor encodes a confirmed ancestor hash for the Engine API.
// If the header is unavailable, the result keeps the unencoded hash for a retry.
// Callers can cache that result even when the header read returns an error.
func (e *EngineBlockDownloader) ResolveValidAncestor(ctx context.Context, hash common.Hash) (ValidAncestor, error) {
	latest, err := e.chainRW.LatestValidHash(ctx, hash)
	if latest == nil {
		return ValidAncestor{hash: hash}, err
	}
	return encodedAncestor(latest), nil
}

func (e *EngineBlockDownloader) reportRejectedDownload(ctx context.Context, confirmedAncestor common.Hash, reason string, hashes ...common.Hash) error {
	ancestor, err := e.ResolveValidAncestor(ctx, confirmedAncestor)
	for _, hash := range hashes {
		e.ReportBadHeaderWithParent(hash, common.Hash{}, ancestor, reason)
	}
	return err
}

// RecordRejectedHeaders keeps the rejected hashes and parent links even if the
// forkchoice caller has timed out. It leaves database lookups to the caller or a retry.
func (e *EngineBlockDownloader) RecordRejectedHeaders(result execmodule.ForkChoiceResult) {
	rejected := result.RejectedHeaders
	var ancestor ValidAncestor
	if result.LatestValidHash == rejected.ParentHash {
		ancestor.hash = rejected.ParentHash
	}
	e.recordRejectedBranch(rejected.Hashes, rejected.ParentHash, ancestor, result.ValidationError)
}

// ReportForkChoiceRejection records the rejected branch and resolves its latest valid ancestor.
// It checks the failed header's parent, or the requested head's parent if execution did not
// identify a failed header. Execution can confirm that parent directly or through a matching
// recovery checkpoint. Otherwise, the downloader checks the cache or asks execution
// whether the parent is valid.
func (e *EngineBlockDownloader) ReportForkChoiceRejection(ctx context.Context, result execmodule.ForkChoiceResult, head, parent common.Hash, descendants ...common.Hash) (*common.Hash, error) {
	hashes := []common.Hash{head}
	if rejected := result.RejectedHeaders; rejected != nil && len(rejected.Hashes) > 0 {
		hashes, parent = rejected.Hashes, rejected.ParentHash
	}
	reportedTip, failedHash := hashes[0], hashes[len(hashes)-1]

	var ancestor ValidAncestor
	var err error
	if parent != (common.Hash{}) && result.LatestValidHash == parent {
		ancestor, err = e.ResolveValidAncestor(ctx, parent)
	} else {
		entry, _ := e.BadHeader(failedHash)
		ancestor, err = e.ValidAncestorForBadPayload(ctx, entry, parent)
	}

	ancestor = e.recordRejectedBranch(hashes, parent, ancestor, result.ValidationError, descendants...)
	if head != reportedTip {
		return e.ReportBadHeaderWithParent(head, common.Hash{}, ancestor, result.ValidationError), err
	}
	return ancestor.latestValidHash(), err
}

func (e *EngineBlockDownloader) recordRejectedBranch(hashes []common.Hash, parent common.Hash, ancestor ValidAncestor, reason string, descendants ...common.Hash) ValidAncestor {
	e.lock.Lock()
	defer e.lock.Unlock()
	tip := parent
	for _, hash := range slices.Backward(hashes) {
		ancestor = e.reportBadHeaderLocked(hash, tip, ancestor, reason)
		tip = hash
	}
	// The forkchoice head and download target may descend from the reported tip.
	// Link them to it so retries can follow the rejection across gaps left by cleanup.
	// A self-link would make ValidAncestorForBadPayload skip the validity check for the tip's parent.
	ancestor.BadAncestorHash = tip
	for _, hash := range descendants {
		if hash != tip {
			e.reportBadHeaderLocked(hash, common.Hash{}, ancestor, reason)
		}
	}
	return ancestor
}

func (e *EngineBlockDownloader) Status() Status {
	return e.status.Load().(Status)
}

// StartDownloading triggers the download process and returns true if the process started or false if it could not.
// chainTip is optional and should be the block tip of the download request, which will be inserted at the end of the procedure if specified.
func (e *EngineBlockDownloader) StartDownloading(hashToDownload common.Hash, chainTip *types.Block, trigger Trigger) bool {
	e.lock.Lock()
	defer e.lock.Unlock()
	if e.status.Load() == Syncing {
		return false
	}
	e.status.Store(Syncing)
	go e.download(e.backgroundCtx, BackwardDownloadRequest{
		MissingHash:      hashToDownload,
		Trigger:          trigger,
		ValidateChainTip: chainTip,
	})
	return true
}

// download is the process that reverse download a specific block hash.
// chainTip is optional and should be the block tip of the download request, which will be inserted at the end of the procedure if specified.
func (e *EngineBlockDownloader) download(ctx context.Context, req BackwardDownloadRequest) {
	err := e.processReq(ctx, req)
	if err != nil {
		args := append(req.LogArgs(), "err", err)
		if errors.Is(err, p2p.ErrChainLengthExceedsLimit) {
			// Expected: gap is unbridgeable by a chain-length-limited download; the EL relies on FCU or staged sync.
			e.logger.Info("[EngineBlockDownloader] backward download skipped — gap exceeds limit, awaiting FCU/staged sync", args...)
		} else if !commonerrors.IsOnlyCanceled(err) {
			e.logger.Warn("[EngineBlockDownloader] could not process backward download request", args...)
		}
		e.status.Store(Idle)
		return
	}
	e.logger.Info("[EngineBlockDownloader] backward download request successfully processed", req.LogArgs()...)
	e.status.Store(Synced)
}

// newPayloadGapExceedsLimit reports whether the head-to-parent gap exceeds maxReorgDepth in either direction.
func newPayloadGapExceedsLimit(currentHeadNum, missingBlockNum, maxReorgDepth uint64) bool {
	return math.AbsoluteDifference(currentHeadNum, missingBlockNum) > maxReorgDepth
}

func (e *EngineBlockDownloader) processReq(ctx context.Context, req BackwardDownloadRequest) error {
	err := e.downloadBlocks(ctx, req)
	if err != nil {
		if errors.Is(err, types.ErrBlockExceedsMaxRlpSize) && req.ValidateChainTip != nil {
			e.ReportBadHeader(req.ValidateChainTip.Hash(), nil, err.Error())
		}
		return fmt.Errorf("could not process backward download of blocks: %w", err)
	}
	e.logger.Info("[EngineBlockDownloader] backward download of blocks finished successfully", req.LogArgs()...)
	if req.ValidateChainTip == nil {
		return nil
	}
	tip := req.ValidateChainTip
	err = e.chainRW.InsertBlock(ctx, tip)
	if err != nil {
		if errors.Is(err, types.ErrBlockExceedsMaxRlpSize) {
			e.ReportBadHeader(tip.Hash(), nil, err.Error())
		}
		return fmt.Errorf("could not insert request chain tip for validation: %w", err)
	}
	status, validationErr, latestValidHash, err := e.chainRW.ValidateChain(ctx, tip)
	if err != nil {
		return fmt.Errorf("request chain tip validation failed: %w", err)
	}
	if status == execmodule.ExecutionStatusTooFarAway || status == execmodule.ExecutionStatusBusy || status == execmodule.ExecutionStatusMissingSegment {
		e.logger.Info("[EngineBlockDownloader] block verification skipped")
		return nil
	}
	if status == execmodule.ExecutionStatusBadBlock {
		if err := e.reportRejectedDownload(ctx, latestValidHash, common.Deref(validationErr), tip.Hash()); err != nil {
			return err
		}
		return errors.New("block segments downloaded are invalid")
	}
	e.logger.Info("[EngineBlockDownloader] blocks verification successful")
	return nil
}

func (e *EngineBlockDownloader) downloadBlocks(ctx context.Context, req BackwardDownloadRequest) error {
	blocksBatchSize := min(e.syncCfg.BlockDownload.WithDefaults().BlocksBatchSize, uint64(e.syncCfg.LoopBlockLimit))
	opts := []p2p.BbdOption{p2p.WithBlocksBatchSize(blocksBatchSize)}
	if req.Trigger == NewPayloadTrigger {
		// MaxReorgDepth caps backward walks during *reorgs* — when the
		// CL pushes a head at-or-below our height on a different
		// chain, refuse to dig deeper than MaxReorgDepth blocks.
		//
		// That cap is wrong for *catch-up*: when the CL pushes a head
		// strictly past our height, we're not reorging — we're
		// receiving a chain we never had. Admin SetHead (mode B)
		// produces exactly this state: EL head deliberately moved
		// back; CL still tracks the forward chain; the gap can be
		// arbitrarily large by operator intent. Capping it as a reorg
		// causes the downloader to fail repeatedly and the chain to
		// wedge.
		//
		// Apply the cap only in the reorg case (req's chain tip is
		// at-or-below our current head). For catch-up, walk back
		// unlimited — the etl-backed walker handles arbitrary depth.
		currentHeader := e.chainRW.CurrentHeader(ctx)
		isCatchUp := currentHeader != nil && req.ValidateChainTip != nil &&
			req.ValidateChainTip.NumberU64() > currentHeader.Number.Uint64()
		if currentHeader != nil {
			opts = append(opts, p2p.WithChainLengthCurrentHead(currentHeader.Number.Uint64()))
		}
		if !isCatchUp {
			opts = append(opts, p2p.WithChainLengthLimit(e.syncCfg.MaxReorgDepth))
			if currentHeader != nil && req.ValidateChainTip != nil &&
				newPayloadGapExceedsLimit(currentHeader.Number.Uint64(), req.ValidateChainTip.NumberU64()-1, e.syncCfg.MaxReorgDepth) {
				return fmt.Errorf(
					"%w: currentHead=%d, parent=%d, limit=%d",
					p2p.ErrChainLengthExceedsLimit,
					currentHeader.Number.Uint64(),
					req.ValidateChainTip.NumberU64()-1,
					e.syncCfg.MaxReorgDepth,
				)
			}
		} else {
			e.logger.Info("[EngineBlockDownloader] catch-up download (no reorg-depth cap)",
				"tip", req.ValidateChainTip.NumberU64(),
				"head", currentHeader.Number.Uint64(),
				"gap", req.ValidateChainTip.NumberU64()-currentHeader.Number.Uint64())
		}
	}
	if req.Trigger == SegmentRecoveryTrigger {
		opts = append(opts, p2p.WithChainLengthLimit(uint64(e.syncCfg.LoopBlockLimit)))
	}
	e.logger.Info("[EngineBlockDownloader] processing backward download of blocks", req.LogArgs()...)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // need to cancel the ctx so that we cancel the download request processing if we err out prematurely
	hr := headerReader{db: e.db, blockReader: e.blockReader}
	feed, err := e.bbd.DownloadBlocksBackwards(ctx, req.MissingHash, hr, opts...)
	if err != nil {
		return err
	}

	var batches batchFeed = feed
	if req.Trigger == FcuTrigger {
		batches = newBatchPrefetcher(ctx, feed, int64(e.syncCfg.BodyCacheLimit))
	}
	logProgressTicker := time.NewTicker(30 * time.Second)
	defer logProgressTicker.Stop()

	var batch p2p.BlockBatchResult
	var insertedBlocksWithoutExec int
	var lastTip *types.Block
	for batch, err = batches.Next(ctx); err == nil && len(batch.Blocks) > 0; batch, err = batches.Next(ctx) {
		blocks := batch.Blocks
		progressLogArgs := []any{
			"from", blocks[0].NumberU64(),
			"fromHash", blocks[0].Hash(),
			"to", blocks[len(blocks)-1].NumberU64(),
			"toHash", blocks[len(blocks)-1].Hash(),
		}
		select {
		case <-logProgressTicker.C:
			e.logger.Info("[EngineBlockDownloader] processing downloaded blocks periodic progress", progressLogArgs...)
		default:
			e.logger.Trace("[EngineBlockDownloader] processing downloaded blocks", progressLogArgs...)
		}
		err := e.chainRW.InsertBlocks(ctx, blocks)
		if err != nil {
			if errors.Is(err, types.ErrBlockExceedsMaxRlpSize) {
				for _, block := range blocks {
					rawBlock := types.RawBlock{Header: block.HeaderNoCopy(), Body: block.RawBody()}
					if rawBlock.ValidateMaxRlpSize(e.chainRW.Config()) != nil {
						e.ReportBadHeader(block.Hash(), nil, err.Error())
						e.ReportBadHeader(req.MissingHash, nil, err.Error())
						break
					}
				}
			}
			return err
		}
		insertedBlocksWithoutExec += len(blocks)
		lastTip = blocks[len(blocks)-1]
		if req.Trigger == FcuTrigger && uint(insertedBlocksWithoutExec) >= e.syncCfg.LoopBlockLimit {
			e.logger.Info(
				"[EngineBlockDownloader] executing downloaded batch as it reached sync loop block limit",
				"to", lastTip.NumberU64(),
				"toHash", lastTip.Hash(),
			)
			err = e.execDownloadedBatch(ctx, lastTip, req.MissingHash)
			if err != nil {
				return err
			}
			insertedBlocksWithoutExec = 0
		}
	}
	if err != nil {
		return err
	}
	if req.Trigger == FcuTrigger && insertedBlocksWithoutExec > 0 && lastTip != nil {
		e.logger.Info(
			"[EngineBlockDownloader] executing final downloaded batch",
			"to", lastTip.NumberU64(),
			"toHash", lastTip.Hash(),
			"blocks", insertedBlocksWithoutExec,
		)
		return e.execDownloadedBatch(ctx, lastTip, req.MissingHash)
	}
	return nil
}

func (e *EngineBlockDownloader) execDownloadedBatch(ctx context.Context, block *types.Block, requested common.Hash) error {
	status, validationErr, lastValidHash, err := e.chainRW.ValidateChain(ctx, block)
	if err != nil {
		return err
	}
	switch status {
	case execmodule.ExecutionStatusBadBlock:
		if err := e.reportRejectedDownload(ctx, lastValidHash, common.Deref(validationErr), block.Hash(), requested); err != nil {
			return err
		}
		return fmt.Errorf("bad block when validating batch download: tip=%s, latestValidHash=%s", block.Hash(), lastValidHash)
	case execmodule.ExecutionStatusTooFarAway:
		e.logger.Debug(
			"[EngineBlockDownloader] skipping validation of block batch download due to exec status too far away",
			"tip", block.Hash(),
			"latestValidHash", lastValidHash,
		)
	case execmodule.ExecutionStatusSuccess: // proceed to UpdateForkChoice
	default:
		return fmt.Errorf(
			"unsuccessful status when validating batch download: status=%s, tip=%s, latestValidHash=%s",
			status,
			block.Hash(),
			lastValidHash,
		)
	}
	result, err := e.chainRW.UpdateForkChoiceResult(ctx, block.Hash(), common.Hash{}, common.Hash{}, e.RecordRejectedHeaders)
	if err != nil {
		return err
	}
	if result.Status == execmodule.ExecutionStatusTooFarAway {
		e.logger.Debug(
			"[EngineBlockDownloader] continuing block batch download after fork choice answered too far away",
			"tip", block.Hash(),
			"latestValidHash", result.LatestValidHash,
			"err", result.ValidationError,
		)
		return nil
	}
	if result.Status == execmodule.ExecutionStatusBadBlock {
		if _, err := e.ReportForkChoiceRejection(ctx, result, block.Hash(), block.ParentHash(), requested); err != nil {
			return err
		}
		return fmt.Errorf("bad block when updating fork choice for batch download: tip=%s, err=%s", block.Hash(), result.ValidationError)
	}
	if result.Status != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf(
			"unsuccessful status when updating fork choice for batch download: status=%s, tip=%s, latestValidHash=%s",
			result.Status,
			block.Hash(),
			result.LatestValidHash,
		)
	}
	return nil
}
