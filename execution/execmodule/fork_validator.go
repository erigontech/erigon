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

package execmodule

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/blockmetrics"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

type BlockTimings [2]time.Duration

const (
	BlockTimingsValidationIndex    = 0
	BlockTimingsFlushExtendingFork = 1
)

const timingsCacheSize = 16

type ForkValidator struct {
	// current memory batch containing chain head that extend canonical fork.
	sharedDom *execctx.SharedDomains
	// notifications accumulated for the extending fork
	extendingForkNotifications *shards.Notifications
	// hash of chain head that extend canonical fork.
	extendingForkHeadHash common.Hash
	extendingForkNumber   uint64
	maxReorgDepth         uint64
	// pipeline executor used for fork validation (ValidateBlock).
	executor    *PipelineExecutor
	blockReader dbservices.FullBlockReader
	// this is the current point where we processed the chain so far.
	currentHeight uint64
	// block hashes that are deemed valid
	validHashes *lru.Cache[common.Hash, bool]

	ctx context.Context

	// we want fork validator to be thread safe so let
	lock sync.Mutex

	timingsCache *lru.Cache[common.Hash, BlockTimings]

	blockMetricsCache *lru.Cache[common.Hash, *blockmetrics.Record]
}

func newForkValidator(ctx context.Context, currentHeight uint64, executor *PipelineExecutor, blockReader dbservices.FullBlockReader, maxReorgDepth uint64, slowBlockThreshold *time.Duration) *ForkValidator {
	validHashes, err := lru.New[common.Hash, bool]("validHashes", int(maxReorgDepth)*8)
	if err != nil {
		panic(err)
	}

	timingsCache, err := lru.New[common.Hash, BlockTimings]("timingsCache", timingsCacheSize)
	if err != nil {
		panic(err)
	}

	var blockMetricsCache *lru.Cache[common.Hash, *blockmetrics.Record]
	if slowBlockThreshold != nil {
		dbg.KVReadLevelledMetrics = true
		blockMetricsCache, err = lru.New[common.Hash, *blockmetrics.Record]("blockMetricsCache", timingsCacheSize)
		if err != nil {
			panic(err)
		}
	}
	return &ForkValidator{
		executor:          executor,
		currentHeight:     currentHeight,
		blockReader:       blockReader,
		ctx:               ctx,
		validHashes:       validHashes,
		timingsCache:      timingsCache,
		blockMetricsCache: blockMetricsCache,
		maxReorgDepth:     maxReorgDepth,
	}
}

// ExtendingForkHeadHash return the fork head hash of the fork that extends the canonical chain.
func (fv *ForkValidator) ExtendingForkHeadHash() common.Hash {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	return fv.extendingForkHeadHash
}

// IsValidated reports whether a payload with this hash already passed validation.
func (fv *ForkValidator) IsValidated(hash common.Hash) bool {
	_, ok := fv.validHashes.Get(hash)
	return ok
}

// NotifyCurrentHeight is to be called at the end of the stage cycle and represent the last processed block.
func (fv *ForkValidator) NotifyCurrentHeight(currentHeight uint64) {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	if fv.currentHeight == currentHeight {
		return
	}
	fv.currentHeight = currentHeight
	// If the head changed, previous assumptions on head are incorrect now.
	if fv.sharedDom != nil {
		fv.sharedDom.Close()
	}
	fv.sharedDom = nil
	fv.extendingForkNotifications = nil
	fv.extendingForkNumber = 0
	fv.extendingForkHeadHash = common.Hash{}
}

// ForgetValidHash reports whether hash was validated before it was forgotten.
func (fv *ForkValidator) ForgetValidHash(hash common.Hash) bool {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	return fv.validHashes.Remove(hash)
}

func (fv *ForkValidator) markValidated(hash common.Hash) {
	fv.validHashes.Add(hash, true)
}

// MergeExtendingFork merges the shared domains of the current extending fork into the current shared domains if fcu chooses its head hash as the fork choice.
func (fv *ForkValidator) MergeExtendingFork(ctx context.Context, tx kv.TemporalTx, sd *execctx.SharedDomains, target *Accumulation) error {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	start := time.Now()
	if fv.sharedDom != nil {
		if err := fv.sharedDom.FlushPendingUpdates(tx); err != nil {
			return err
		}
		sdTxNum, _, err := sd.SeekCommitment(ctx, tx)
		if err != nil {
			return err
		}
		otherTxNum, _, err := fv.sharedDom.SeekCommitment(ctx, tx)
		if err != nil {
			return err
		}
		err = sd.Merge(ctx, sdTxNum, fv.sharedDom, otherTxNum)
		if err != nil {
			return err
		}
	}
	timings, _ := fv.timingsCache.Get(fv.extendingForkHeadHash)
	timings[BlockTimingsFlushExtendingFork] = time.Since(start)
	fv.timingsCache.Add(fv.extendingForkHeadHash, timings)
	fv.extendingForkNotifications.Accumulator.AppendAndReset(target.Accumulator)
	fv.extendingForkNotifications.RecentReceipts.MoveEntriesTo(target.RecentReceipts)
	// Clean extending fork data
	fv.sharedDom = nil
	fv.extendingForkHeadHash = common.Hash{}
	fv.extendingForkNumber = 0
	fv.extendingForkNotifications = nil
	return nil
}

type HasDiff interface {
	Diff() (*membatchwithdb.MemoryDiff, error)
}

// ValidatePayload checks a payload against canonical state. It validates a
// fork after staging an unwind to the common canonical ancestor and accepts a
// payload when required chain data is unavailable. Before a fork unwind it
// invokes ensureReadAheadSuspended, which must idempotently acquire a
// caller-owned suspension lasting until validation stops reading staged state;
// an acquisition error aborts validation before the unwind. With revalidate, a
// payload that passed validation before is executed again, so sd holds its state.
func (fv *ForkValidator) ValidatePayload(ctx context.Context, sd *execctx.SharedDomains, tx kv.TemporalRwTx, header *types.Header, body *types.Body, revalidate bool, ensureReadAheadSuspended func() error, logger log.Logger) (status engine_types.EngineStatus, latestValidHash common.Hash, validationError error, criticalError error) {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	defer func() {
		if sd != nil {
			sd.Close()
		}
	}()
	if fv.executor == nil {
		status = engine_types.AcceptedStatus
		return
	}
	hash := header.Hash()
	number := header.Number.Uint64()

	// If the block is stored within the side fork it means it was already validated.
	if _, ok := fv.validHashes.Get(hash); ok && !revalidate {
		status = engine_types.ValidStatus
		latestValidHash = hash
		return
	}

	// if the block is not in range of maxReorgDepth from head then we do not validate it.
	if math.AbsoluteDifference(fv.currentHeight, header.Number.Uint64()) > fv.maxReorgDepth {
		status = engine_types.AcceptedStatus
		return
	}
	var foundCanonical bool
	foundCanonical, criticalError = fv.blockReader.IsCanonical(fv.ctx, tx, hash, number)
	if criticalError != nil {
		return
	}
	if foundCanonical {
		var executedTo uint64
		if executedTo, criticalError = stages.GetStageProgress(tx, stages.Execution); criticalError != nil {
			return
		}
		if executedTo >= number {
			status = engine_types.ValidStatus
			latestValidHash = header.Hash()
			return
		}
	}
	// Let's assemble the side fork backwards
	currentHash := header.ParentHash
	unwindPoint := number - 1
	foundCanonical, criticalError = fv.blockReader.IsCanonical(fv.ctx, tx, currentHash, unwindPoint)
	if criticalError != nil {
		return
	}

	logger.Trace("Execution ForkValidator.ValidatePayload", "foundCanonical", foundCanonical, "currentHash", currentHash, "unwindPoint", unwindPoint)

	var bodiesChain []*types.Body
	var headersChain []*types.Header
	for !foundCanonical {
		var (
			header *types.Header
			body   *types.Body
		)
		header, criticalError = fv.blockReader.Header(fv.ctx, tx, currentHash, unwindPoint)
		if criticalError != nil {
			return
		}
		if header == nil {
			// We miss some components so we did not check validity.
			status = engine_types.AcceptedStatus
			return
		}
		body, criticalError = fv.blockReader.BodyWithTransactions(fv.ctx, tx, currentHash, unwindPoint)
		if criticalError != nil {
			return
		}
		if body == nil {
			criticalError = fmt.Errorf("found chain gap in block body at hash %s, number %d", currentHash, unwindPoint)
			return
		}

		headersChain = append([]*types.Header{header}, headersChain...)
		bodiesChain = append([]*types.Body{body}, bodiesChain...)

		currentHash = header.ParentHash
		unwindPoint = header.Number.Uint64() - 1
		foundCanonical, criticalError = fv.blockReader.IsCanonical(fv.ctx, tx, currentHash, unwindPoint)
		if criticalError != nil {
			return
		}
		logger.Trace("Execution ForkValidator.ValidatePayload", "foundCanonical", foundCanonical, "currentHash", currentHash, "unwindPoint", unwindPoint)
	}
	// Do not set an unwind point if we are already there.
	if unwindPoint == fv.currentHeight {
		unwindPoint = 0
	}
	if unwindPoint != 0 {
		if criticalError = ensureReadAheadSuspended(); criticalError != nil {
			return
		}
	}
	if fv.sharedDom != nil {
		fv.sharedDom.Close()
	}
	fv.sharedDom = sd
	sd = nil
	// Use the validation pipeline's own notifications object so that state
	// changes accumulated by exec3 during ValidateBlock are visible here.
	// Reset accumulator and receipts to match main's behaviour of creating
	// a fresh Sync (and thus fresh notifications) per validation call.
	fv.extendingForkNotifications = fv.executor.ValidationNotifications()
	fv.extendingForkNotifications.Accumulator.Reset()
	fv.extendingForkNotifications.RecentReceipts.Clear()
	status, latestValidHash, validationError, criticalError = fv.validateAndStorePayload(fv.sharedDom, tx, header, body, unwindPoint, headersChain, bodiesChain)

	if fv.sharedDom != nil &&
		(criticalError != nil || status == engine_types.InvalidStatus || status == engine_types.AcceptedStatus) {
		fv.sharedDom.Close()
		fv.sharedDom = nil
	}

	return
}

// clear wipes out current extending fork data, this method is called after fcu is called,
// because fcu decides what the head is and after the call is done all the non-chosen forks are
// to be considered obsolete.
func (fv *ForkValidator) clear() {
	fv.extendingForkHeadHash = common.Hash{}
	fv.extendingForkNumber = 0
	if fv.sharedDom != nil {
		fv.sharedDom.Close()
	}
	fv.sharedDom = nil
}

// ClearWithUnwind wipes out current extending fork data.
func (fv *ForkValidator) ClearWithUnwind() {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	fv.clear()
}

type extendingFork struct {
	sharedDom      *execctx.SharedDomains
	accumulator    *shards.Accumulator
	recentReceipts *shards.RecentReceipts
	headHash       common.Hash
	number         uint64
}

// detachExtendingFork moves the extending fork out of fv without closing it.
// It returns nil when there is none or when hash is its head. The shared
// validation notifications are copied out, since the next validation resets them.
func (fv *ForkValidator) detachExtendingFork(hash common.Hash) *extendingFork {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	if fv.sharedDom == nil || fv.extendingForkHeadHash == hash {
		return nil
	}
	f := &extendingFork{
		sharedDom:      fv.sharedDom,
		accumulator:    shards.NewAccumulator(),
		recentReceipts: shards.NewRecentReceipts(512),
		headHash:       fv.extendingForkHeadHash,
		number:         fv.extendingForkNumber,
	}
	if fv.extendingForkNotifications != nil {
		fv.extendingForkNotifications.Accumulator.AppendAndReset(f.accumulator)
		fv.extendingForkNotifications.RecentReceipts.MoveEntriesTo(f.recentReceipts)
	}
	fv.sharedDom = nil
	fv.extendingForkHeadHash = common.Hash{}
	fv.extendingForkNumber = 0
	return f
}

// restoreExtendingFork replaces the current extending fork with f.
func (fv *ForkValidator) restoreExtendingFork(f *extendingFork) {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	fv.clear()
	fv.sharedDom = f.sharedDom
	fv.extendingForkHeadHash = f.headHash
	fv.extendingForkNumber = f.number
	fv.extendingForkNotifications = fv.executor.ValidationNotifications()
	fv.extendingForkNotifications.Accumulator.Reset()
	fv.extendingForkNotifications.RecentReceipts.Clear()
	f.accumulator.AppendAndReset(fv.extendingForkNotifications.Accumulator)
	f.recentReceipts.MoveEntriesTo(fv.extendingForkNotifications.RecentReceipts)
}

// validateAndStorePayload validate and store a payload fork chain if such chain results valid.
func (fv *ForkValidator) validateAndStorePayload(sd *execctx.SharedDomains, tx kv.TemporalRwTx, header *types.Header, body *types.Body, unwindPoint uint64, headersChain []*types.Header, bodiesChain []*types.Body,
) (status engine_types.EngineStatus, latestValidHash common.Hash, validationError error, criticalError error) {
	start := time.Now()
	headersChain = append(headersChain, header)
	bodiesChain = append(bodiesChain, body)
	hash := header.Hash()
	number := header.Number.Uint64()
	var beforeIO blockmetrics.Sample
	if fv.blockMetricsCache != nil {
		sd.TakeCommitmentTime() // discard anything left by an earlier block
		beforeIO = blockmetrics.Take(sd.Metrics(), sd.NonExecMetrics())
	}
	if err := fv.executor.ValidateBlock(sd, tx, unwindPoint, headersChain, bodiesChain); err != nil {
		switch {
		case errors.Is(err, rules.ErrInvalidBlock):
			validationError = err
		case errors.Is(err, stageloop.ErrStateStepHasMoreWork):
			status = engine_types.AcceptedStatus
			return
		default:
			criticalError = fmt.Errorf("validateAndStorePayload: %w", err)
			return
		}
	}
	validation := time.Since(start)
	fv.timingsCache.Add(hash, BlockTimings{validation, 0})
	fv.recordBlockMetrics(sd, header, body, hash, &beforeIO, len(headersChain), validation, fv.executor.lastValidationExecStageTiming())

	latestValidHash = hash
	fv.extendingForkHeadHash = hash
	fv.extendingForkNumber = number
	if validationError != nil {
		var latestValidNumber uint64
		latestValidNumber, criticalError = stages.GetStageProgress(tx, stages.Execution)

		if criticalError != nil {
			return
		}
		// No latestValidHash can be proven: the run also covered unexecuted canonical ancestors.
		// A header failure executed nothing and rejects the payload itself.
		if latestValidNumber+1 < headersChain[0].Number.Uint64() {
			latestValidHash = common.Hash{}
			fv.extendingForkHeadHash = common.Hash{}
			fv.extendingForkNumber = 0
			if errors.Is(validationError, rules.ErrInvalidHeader) {
				status = engine_types.InvalidStatus
				return
			}
			status, validationError = engine_types.AcceptedStatus, nil
			return
		}
		var ok bool
		latestValidHash, ok, criticalError = fv.blockReader.CanonicalHash(fv.ctx, tx, latestValidNumber)
		if criticalError != nil {
			return
		}
		if !ok {
			criticalError = fmt.Errorf("canonical hash not found: %d", latestValidNumber)
			return
		}
		status = engine_types.InvalidStatus
		fv.extendingForkHeadHash = common.Hash{}
		fv.extendingForkNumber = 0
		return
	}
	fv.validHashes.Add(hash, true)
	status = engine_types.ValidStatus
	return
}

// GetTimings returns the timings of the last block validation.
func (fv *ForkValidator) GetTimings(hash common.Hash) BlockTimings {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	if timings, ok := fv.timingsCache.Get(hash); ok {
		return timings
	}
	return BlockTimings{}
}

func (fv *ForkValidator) recordBlockMetrics(sd *execctx.SharedDomains, header *types.Header, body *types.Body, hash common.Hash, beforeIO *blockmetrics.Sample, blocksValidated int, validation, execStage time.Duration) {
	if fv.blockMetricsCache == nil {
		return
	}
	// One call validates the whole fork; the header describes only the tip.
	if blocksValidated != 1 {
		sd.TakeCommitmentTime()
		return
	}
	stateHash := sd.TakeCommitmentTime()
	rec := &blockmetrics.Record{
		Number:     header.Number.Uint64(),
		Hash:       hash,
		GasUsed:    header.GasUsed,
		StateHash:  stateHash,
		Validation: validation,
	}
	if body != nil {
		rec.TxCount = len(body.Transactions)
	}
	rec.Accounts, rec.Storage, rec.Code, rec.CountersValid = blockmetrics.Take(sd.Metrics(), sd.NonExecMetrics()).Since(*beforeIO)
	rec.Execution = max(execStage-stateHash, 0)
	fv.blockMetricsCache.Add(hash, rec)
}

func (fv *ForkValidator) TakeBlockMetrics(hash common.Hash) *blockmetrics.Record {
	if fv.blockMetricsCache == nil {
		return nil
	}
	if rec, ok := fv.blockMetricsCache.Get(hash); ok {
		fv.blockMetricsCache.Remove(hash)
		return rec
	}
	return nil
}

func (fv *ForkValidator) ExtendingFork() (common.Hash, uint64, *execctx.SharedDomains) {
	fv.lock.Lock()
	defer fv.lock.Unlock()
	return fv.extendingForkHeadHash, fv.extendingForkNumber, fv.sharedDom
}
