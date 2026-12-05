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
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/erigontech/erigon/common"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/common/log/v3"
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
	LastValidAncestor common.Hash
	ValidationErr     string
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
	badHeaders, err := lru.New[common.Hash, BadHeaderEntry](96)
	if err != nil {
		panic(fmt.Errorf("failed to create badHeaders cache: %w", err))
	}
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
		badHeaders:    badHeaders,
	}
}

func (e *EngineBlockDownloader) ReportBadHeader(badHeader, lastValidAncestor common.Hash, validationErr string) {
	e.badHeaders.Add(badHeader, BadHeaderEntry{LastValidAncestor: lastValidAncestor, ValidationErr: validationErr})
}

func (e *EngineBlockDownloader) IsBadHeader(h common.Hash) (bad bool, lastValidAncestor common.Hash, validationErr string) {
	entry, ok := e.badHeaders.Get(h)
	if !ok {
		return false, common.Hash{}, ""
	}
	return true, entry.LastValidAncestor, entry.ValidationErr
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
			e.ReportBadHeader(req.ValidateChainTip.Hash(), common.Hash{}, err.Error())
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
			e.ReportBadHeader(tip.Hash(), common.Hash{}, err.Error())
		}
		return fmt.Errorf("could not insert request chain tip for validation: %w", err)
	}
	status, validationErr, latestValidHash, err := e.chainRW.ValidateChain(ctx, tip)
	if err != nil {
		return fmt.Errorf("request chain tip validation failed: %w", err)
	}
	if status == execmodule.ExecutionStatusTooFarAway || status == execmodule.ExecutionStatusBusy {
		e.logger.Info("[EngineBlockDownloader] block verification skipped")
		return nil
	}
	if status == execmodule.ExecutionStatusBadBlock {
		e.ReportBadHeader(tip.Hash(), latestValidHash, common.Deref(validationErr))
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
						e.ReportBadHeader(block.Hash(), common.Hash{}, err.Error())
						e.ReportBadHeader(req.MissingHash, common.Hash{}, err.Error())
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
		ve := common.Deref(validationErr)
		e.ReportBadHeader(block.Hash(), lastValidHash, ve)
		e.ReportBadHeader(requested, lastValidHash, ve)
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
	fcuStatus, validationErr, lastValidHash, err := e.chainRW.UpdateForkChoice(ctx, block.Hash(), common.Hash{}, common.Hash{}, 0)
	if err != nil {
		return err
	}
	if fcuStatus == execmodule.ExecutionStatusTooFarAway {
		e.logger.Debug(
			"[EngineBlockDownloader] continuing block batch download after fork choice answered too far away",
			"tip", block.Hash(),
			"latestValidHash", lastValidHash,
			"err", common.Deref(validationErr),
		)
		return nil
	}
	if fcuStatus == execmodule.ExecutionStatusBadBlock {
		ve := common.Deref(validationErr)
		e.ReportBadHeader(block.Hash(), common.Hash{}, ve)
		e.ReportBadHeader(requested, common.Hash{}, ve)
		return fmt.Errorf("bad block when updating fork choice for batch download: tip=%s, err=%s", block.Hash(), ve)
	}
	if fcuStatus != execmodule.ExecutionStatusSuccess {
		return fmt.Errorf(
			"unsuccessful status when updating fork choice for batch download: status=%s, tip=%s, latestValidHash=%s",
			fcuStatus,
			block.Hash(),
			lastValidHash,
		)
	}
	return nil
}
