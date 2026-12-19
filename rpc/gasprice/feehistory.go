// Copyright 2021 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package gasprice

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/holiman/uint256"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	commonlru "github.com/erigontech/erigon/common/lru"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/rpc"
)

var (
	ErrInvalidPercentile = errors.New("invalid reward percentile")
	ErrRequestBeyondHead = errors.New("request beyond head block")
)

const (
	// maxFeeHistory is the maximum number of blocks that can be retrieved for a
	// fee history request.
	maxFeeHistory = 1024
	// maxQueryLimit is the max number of requested percentiles.
	maxQueryLimit = 100
	// feeHistoryCacheSize is the number of processed block results to keep in LRU cache.
	feeHistoryCacheSize = 2048
	// maxBlockFetchers is the number of goroutines used in the parallel block fetch loop.
	maxBlockFetchers = 4
)

// cacheKey identifies a processed block in the fee history cache. Above the
// frozen boundary the header hash is part of the key, so an entry lives
// exactly as long as the block itself: a same-height sibling (reorg, or an
// in-flight block replaced before its commit lands) has a different hash and
// misses. At or below the boundary the mapping is immutable and the hash
// stays zero: the number alone identifies the block, with no per-block
// resolution on the hit path.
type cacheKey struct {
	hash   common.Hash
	number uint64
}

type feeHistoryHeaderReader interface {
	FeeHistoryHeaders(context.Context, uint64, []common.Hash) ([]*types.Header, error)
}

// processedFees holds the computed fee data for a single block.
// This is what gets stored in the LRU cache.
type processedFees struct {
	baseFee, nextBaseFee         hexutil.U256
	blobBaseFee, nextBlobBaseFee hexutil.U256
	gasUsedRatio                 float64
	blobGasUsedRatio             float64
	parentHash                   common.Hash
	// tips serves the rewards of any percentile set, so one entry per block covers every request;
	// nil when the block's transactions were not loaded.
	tips []txGasAndReward
}

// FeeHistoryCache is an opaque LRU cache for fee history block data.
// It is safe for concurrent use.
type FeeHistoryCache struct {
	c *commonlru.Cache[cacheKey, processedFees]
}

// NewFeeHistoryCache creates a new fee history cache.
func NewFeeHistoryCache() *FeeHistoryCache {
	return &FeeHistoryCache{c: commonlru.NewCache[cacheKey, processedFees](feeHistoryCacheSize)}
}

func (fc *FeeHistoryCache) get(k cacheKey) (processedFees, bool) {
	return fc.c.Get(k)
}

// add stores v, but a result without tips never replaces an entry that has them.
func (fc *FeeHistoryCache) add(k cacheKey, v processedFees) {
	if v.tips == nil {
		if prev, ok := fc.c.Peek(k); ok && prev.tips != nil {
			return
		}
	}
	fc.c.Add(k, v)
}

// blockFees represents a single block for processing
type blockFees struct {
	// set by the caller
	blockNumber uint64
	header      *types.Header
	block       *types.Block // only set if reward percentiles are requested
	receipts    types.Receipts
	// filled by processBlock
	results processedFees
	err     error
}

// txGasAndReward is sorted in ascending order based on reward; once sorted, gasUsed is cumulative.
type (
	txGasAndReward struct {
		gasUsed uint64
		reward  uint256.Int
	}
	sortGasAndReward []txGasAndReward
)

func (s sortGasAndReward) Len() int { return len(s) }
func (s sortGasAndReward) Swap(i, j int) {
	s[i], s[j] = s[j], s[i]
}

func (s sortGasAndReward) Less(i, j int) bool {
	return s[i].reward.Cmp(&s[j].reward) < 0
}

// processBlock fills bf.results from bf.header; when bf.block is set it also collects the effective tips,
// so set it only when rewards are requested.
func (oracle *Oracle) processBlock(bf *blockFees, chainconfig *chain.Config) {
	if bf.header.BaseFee != nil {
		bf.results.baseFee = hexutil.U256(*bf.header.BaseFee)
	}
	if chainconfig.IsLondon(bf.blockNumber + 1) {
		bf.results.nextBaseFee = hexutil.U256(*misc.CalcBaseFee(chainconfig, bf.header))
	}

	// Fill in blob base fee and next blob base fee.
	if excessBlobGas := bf.header.ExcessBlobGas; excessBlobGas != nil {
		blobBaseFee256, err := misc.GetBlobGasPrice(chainconfig, *excessBlobGas, bf.header.Time)
		if err != nil {
			bf.err = err
			return
		}
		nextBlockTime := bf.header.Time + chainconfig.SecondsPerSlot()
		nextBlobBaseFee256, err := misc.GetBlobGasPrice(chainconfig, misc.CalcExcessBlobGas(chainconfig, bf.header, nextBlockTime), nextBlockTime)
		if err != nil {
			bf.err = err
			return
		}
		bf.results.blobBaseFee = hexutil.U256(blobBaseFee256)
		bf.results.nextBlobBaseFee = hexutil.U256(nextBlobBaseFee256)
	}
	bf.results.gasUsedRatio = float64(bf.header.GasUsed) / float64(bf.header.GasLimit)

	if blobGasUsed := bf.header.BlobGasUsed; blobGasUsed != nil && chainconfig.GetMaxBlobGasPerBlock(bf.header.Time) != 0 {
		bf.results.blobGasUsedRatio = float64(*blobGasUsed) / float64(chainconfig.GetMaxBlobGasPerBlock(bf.header.Time))
	}

	bf.results.parentHash = bf.header.ParentHash
	if bf.block == nil {
		return // header-only: rewards were not requested
	}
	if bf.receipts == nil && len(bf.block.Transactions()) != 0 {
		oracle.log.Error("Receipts are missing while reward percentiles are requested")
		return
	}
	sorter := make(sortGasAndReward, len(bf.block.Transactions()))
	baseFee := uint256.NewInt(0)
	if bf.block.BaseFee() != nil {
		baseFee.Set(bf.block.BaseFee())
	}
	for i, txn := range bf.block.Transactions() {
		gasUsed := bf.receipts[i].GasUsed
		reward, err := ethutils.ReceiptGasTip(txn, gasUsed, baseFee, (*uint256.Int)(&bf.results.blobBaseFee))
		if err != nil {
			bf.err = err
			return
		}
		sorter[i] = txGasAndReward{gasUsed: gasUsed, reward: reward}
	}
	sort.Sort(sorter)
	var sumGasUsed uint64
	for i := range sorter {
		sumGasUsed += sorter[i].gasUsed
		sorter[i].gasUsed = sumGasUsed
	}
	bf.results.tips = sorter
}

// rewards returns the tip at each percentile of the gas that the receipts record.
// This total can differ from the header's gas used: since EIP-7778 the header counts gas before refunds,
// and since EIP-8037 it is the larger of the execution and state gas sums.
func (p *processedFees) rewards(percentiles []float64) []hexutil.U256 {
	out := make([]hexutil.U256, len(percentiles))
	if len(p.tips) == 0 {
		return out
	}
	totalGasUsed := p.tips[len(p.tips)-1].gasUsed
	for i, pct := range percentiles {
		threshold := uint64(float64(totalGasUsed) * pct / 100)
		idx := sort.Search(len(p.tips)-1, func(j int) bool { return p.tips[j].gasUsed >= threshold })
		out[i] = hexutil.U256(p.tips[idx].reward)
	}
	return out
}

// resolveBlockRange resolves the specified block range to absolute block numbers while also
// enforcing backend specific limitations. The pending block and corresponding receipts are
// also returned if requested and available.
// An error is returned for an invalid block number, a failed head or header read, or a
// range beyond the head. If there are no retrievable blocks in the specified range then
// zero block count is returned with no error.
func (oracle *Oracle) resolveBlockRange(ctx context.Context, lastBlock rpc.BlockNumber, blocks, maxHistory int) (*types.Block, []*types.Receipt, uint64, int, error) {
	var (
		headBlock       rpc.BlockNumber
		pendingBlock    *types.Block
		pendingReceipts types.Receipts
	)
	// query either pending block or head header and set headBlock
	if lastBlock == rpc.PendingBlockNumber {
		if pendingBlock, pendingReceipts = oracle.backend.PendingBlockAndReceipts(); pendingBlock != nil {
			lastBlock = rpc.BlockNumber(pendingBlock.NumberU64())
			headBlock = lastBlock - 1
		} else {
			// Pending block not supported by backend, process until latest block.
			// blocks is decremented to preserve the same oldestBlock (= lastBlock+1-blocks)
			// regardless of whether the pending block is available or not: without this
			// adjustment, the absence of the pending block would shift the window one block
			// further back in history, returning a different oldestBlock to the caller.
			lastBlock = rpc.LatestBlockNumber
			blocks--
			if blocks == 0 {
				return nil, nil, 0, 0, nil
			}
		}
	}
	if pendingBlock == nil {
		// if pending block is not fetched then we retrieve the head block number
		headBlockNumber, err := oracle.backend.GetLatestBlockNumber()
		if err != nil {
			return nil, nil, 0, 0, err
		}
		headBlock = rpc.BlockNumber(headBlockNumber)
	}
	if lastBlock == rpc.LatestBlockNumber {
		lastBlock = headBlock
	} else if lastBlock < 0 {
		// we have known reserved values for special block markers that can be negative
		if lastBlock < rpc.EarliestBlockNumber {
			return nil, nil, 0, 0, fmt.Errorf("invalid block number %d", lastBlock)
		}
		lastBlockHeader, err := oracle.backend.HeaderByNumber(ctx, lastBlock)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		if lastBlockHeader == nil {
			return nil, nil, 0, 0, nil
		}
		lastBlock = rpc.BlockNumber(lastBlockHeader.Number.Uint64())
	}
	if pendingBlock == nil && lastBlock > headBlock {
		return nil, nil, 0, 0, fmt.Errorf("%w: requested %d, head %d", ErrRequestBeyondHead, lastBlock, headBlock)
	}
	if maxHistory != 0 {
		// limit retrieval to the given number of latest blocks
		if tooOldCount := int64(headBlock) - int64(maxHistory) - int64(lastBlock) + int64(blocks); tooOldCount > 0 {
			// tooOldCount is the number of requested blocks that are too old to be served
			if int64(blocks) > tooOldCount {
				blocks -= int(tooOldCount)
			} else {
				return nil, nil, 0, 0, nil
			}
		}
	}
	// ensure not trying to retrieve before genesis
	if rpc.BlockNumber(blocks) > lastBlock+1 {
		blocks = int(lastBlock + 1)
	}
	return pendingBlock, pendingReceipts, uint64(lastBlock), blocks, nil
}

// FeeHistory returns data relevant for fee estimation based on the specified range of blocks.
// The range can be specified either with absolute block numbers or ending with the latest
// or pending block. Backends may or may not support gathering data from the pending block
// or blocks older than a certain age (specified in maxHistory). The first block of the
// actually processed range is returned to avoid ambiguity when parts of the requested range
// are not available or when the head has changed during processing this request.
// Three arrays are returned based on the processed blocks:
//   - reward: the requested percentiles of effective priority fees per gas of transactions in each
//     block, sorted in ascending order and weighted by gas used.
//   - baseFee: base fee per gas in the given block
//   - gasUsedRatio: gasUsed/gasLimit in the given block
//
// Note: baseFee includes the next block after the newest of the returned range, because this
// value can be derived from the newest block.
func (oracle *Oracle) FeeHistory(ctx context.Context, blocks int, unresolvedLastBlock rpc.BlockNumber, rewardPercentiles []float64) (*big.Int, [][]hexutil.U256, []hexutil.U256, []float64, []hexutil.U256, []float64, error) {
	if blocks < 1 {
		return common.Big0, nil, nil, nil, nil, nil, nil // returning with no data and no error means there are no retrievable blocks
	}
	if blocks > maxFeeHistory {
		oracle.log.Warn("Sanitizing fee history length", "requested", blocks, "truncated", maxFeeHistory)
		blocks = maxFeeHistory
	}
	if len(rewardPercentiles) > maxQueryLimit {
		return common.Big0, nil, nil, nil, nil, nil, fmt.Errorf("%w: over the query limit %d", ErrInvalidPercentile, maxQueryLimit)
	}
	for i, p := range rewardPercentiles {
		if p < 0 || p > 100 {
			return common.Big0, nil, nil, nil, nil, nil, fmt.Errorf("%w: %f", ErrInvalidPercentile, p)
		}
		if i > 0 && p <= rewardPercentiles[i-1] {
			return common.Big0, nil, nil, nil, nil, nil, fmt.Errorf("%w: #%d:%f >= #%d:%f", ErrInvalidPercentile, i-1, rewardPercentiles[i-1], i, p)
		}
	}
	// Only process blocks if reward percentiles were requested
	maxHistory := oracle.maxHeaderHistory
	if len(rewardPercentiles) != 0 {
		maxHistory = oracle.maxBlockHistory
	}
	var (
		pendingBlock    *types.Block
		pendingReceipts []*types.Receipt
		err             error
	)
	pendingBlock, pendingReceipts, lastBlock, blocks, err := oracle.resolveBlockRange(ctx, unresolvedLastBlock, blocks, maxHistory)
	if err != nil || blocks == 0 {
		return common.Big0, nil, nil, nil, nil, nil, err
	}
	oldestBlock := lastBlock + 1 - uint64(blocks)

	// Reward percentiles need receipt gas usage. The other series use headers alone.
	// For mined blocks, the reward range stops before the first unexecuted block
	// or one whose gas usage is unavailable after pruning.
	if len(rewardPercentiles) != 0 {
		if err := oracle.backend.CheckBlockRewardsAvailable(ctx, oldestBlock); err != nil {
			if errors.Is(err, state.ErrPruned) {
				// A pruned oldest block gives an empty range.
				err = nil
			}
			return common.Big0, nil, nil, nil, nil, nil, err
		}
	}

	// blockResult holds the computed data for a single block slot.
	type blockResult struct {
		processed processedFees
		hasResult bool
		missing   bool
	}

	var (
		blockResults = make([]blockResult, blocks)
		reward       = make([][]hexutil.U256, blocks)
		baseFee      = make([]hexutil.U256, blocks+1)
		gasUsedRatio = make([]float64, blocks)
		blobBaseFee  = make([]hexutil.U256, blocks+1)
	)
	var next atomic.Uint64
	next.Store(oldestBlock)

	// Pre-fetch chain config once using the main backend (safe: single goroutine).
	chainconfig := oracle.backend.ChainConfig()
	var frozenBound uint64
	if oracle.historyCache != nil {
		frozenBound = oracle.backend.FrozenBlocks()
	}

	// Unfrozen heights are cached by hash, so a reorged-out block can no longer
	// be found under its number. A cached block names its parent, so the hit loop
	// walks down from the canonical hash of the top height and scans the rest
	// once, from the first height it cannot name — resolving them per block costs
	// a remote round trip each in rpcdaemon mode. Heights left unresolved (scan
	// error, beyond the head) are simply not cached.
	var hotFrom uint64
	var hotHashes []common.Hash
	resolveHot := func(from, to uint64) {
		hashes, err := oracle.backend.CanonicalHashes(ctx, from, to)
		if err != nil {
			oracle.log.Debug("fee history: canonical range unresolved, serving uncached", "from", from, "to", to, "err", err)
			return
		}
		copy(hotHashes[from-hotFrom:], hashes)
	}
	if oracle.historyCache != nil && lastBlock > frozenBound {
		hotFrom = max(oldestBlock, frozenBound+1)
		hotHashes = make([]common.Hash, lastBlock-hotFrom+1)
		top := lastBlock
		if pendingBlock != nil {
			top = pendingBlock.NumberU64() - 1 // the pending slot is never cached
		}
		if top >= hotFrom {
			resolveHot(top, top)
		}
	}

	cacheKeyOf := func(blockNumber uint64) (key cacheKey, byHash, cacheable bool) {
		cacheable = oracle.historyCache != nil
		key = cacheKey{number: blockNumber}
		if cacheable && blockNumber > frozenBound {
			hotIdx := int(blockNumber - hotFrom)
			if hotIdx < len(hotHashes) && hotHashes[hotIdx] != (common.Hash{}) {
				key.hash = hotHashes[hotIdx]
				byHash = true
			} else {
				cacheable = false
			}
		}
		return key, byHash, cacheable
	}

	// An entry without tips does not serve rewards.
	servesRequest := func(v processedFees) bool {
		return v.tips != nil || len(rewardPercentiles) == 0
	}

	// Cache hits are served here: every fetcher forks a read transaction, and a fork
	// takes the database's reader-slot lock.
	misses := 0
	scanned := false
	for i := blocks - 1; i >= 0; i-- {
		blockNumber := oldestBlock + uint64(i)
		// The pending block comes from the mining cache and is rebuilt
		// continuously, so its results are never memoized.
		if pendingBlock != nil && blockNumber >= pendingBlock.NumberU64() {
			fees := &blockFees{blockNumber: blockNumber, header: pendingBlock.Header()}
			if len(rewardPercentiles) != 0 {
				fees.block, fees.receipts = pendingBlock, pendingReceipts
			}
			oracle.processBlock(fees, chainconfig)
			if fees.err != nil {
				return common.Big0, nil, nil, nil, nil, nil, fees.err
			}
			blockResults[blockNumber-oldestBlock] = blockResult{processed: fees.results, hasResult: true}
			continue
		}
		if blockNumber >= hotFrom && hotHashes != nil && hotHashes[blockNumber-hotFrom] == (common.Hash{}) && !scanned {
			scanned = true
			resolveHot(hotFrom, blockNumber)
		}
		if key, byHash, cacheable := cacheKeyOf(blockNumber); cacheable {
			if v, ok := oracle.historyCache.get(key); ok {
				if byHash && blockNumber > hotFrom && hotHashes[blockNumber-1-hotFrom] == (common.Hash{}) {
					hotHashes[blockNumber-1-hotFrom] = v.parentHash
				}
				if servesRequest(v) {
					blockResults[blockNumber-oldestBlock] = blockResult{processed: v, hasResult: true}
					continue
				}
			}
		}
		misses++
	}
	if err := ctx.Err(); err != nil {
		return common.Big0, nil, nil, nil, nil, nil, err
	}

	if reader, ok := oracle.backend.(feeHistoryHeaderReader); ok && len(rewardPercentiles) == 0 && misses > 1 && misses == blocks && len(hotHashes) == blocks && !slices.Contains(hotHashes, common.Hash{}) {
		headers, err := reader.FeeHistoryHeaders(ctx, hotFrom, hotHashes)
		if err != nil {
			oracle.log.Debug("fee history: falling back to individual header reads", "err", err)
		} else if len(headers) == blocks {
			for i, header := range headers {
				if header == nil {
					continue
				}
				key := cacheKey{number: hotFrom + uint64(i), hash: hotHashes[i]}
				fees := &blockFees{blockNumber: key.number, header: header}
				oracle.processBlock(fees, chainconfig)
				if fees.err != nil {
					return common.Big0, nil, nil, nil, nil, nil, fees.err
				}
				blockResults[i] = blockResult{processed: fees.results, hasResult: true}
				oracle.historyCache.add(key, fees.results)
				misses--
			}
		}
		if err := ctx.Err(); err != nil {
			return common.Big0, nil, nil, nil, nil, nil, err
		}
	}

	// Launch up to maxBlockFetchers goroutines. Each goroutine opens its own
	// TemporalTx via Fork so MDBX transactions are never shared across goroutines.
	// When Fork is not supported (returns nil backend), a single goroutine falls back
	// to using the main backend sequentially; the others exit immediately to
	// avoid concurrent access on the shared transaction.
	if misses > 0 {
		if err := oracle.backend.PrepareFork(ctx); err != nil {
			oracle.log.Debug("fee history: parent identity unresolved, serving sequentially", "err", err)
		}
	}
	g, fetchCtx := errgroup.WithContext(ctx)
	var seqOnce atomic.Int32 // CAS flag: 0 = available, 1 = sequential mode claimed
	for range min(maxBlockFetchers, misses) {
		g.Go(func() error {
			localBackend, cleanup, forkErr := oracle.backend.Fork(fetchCtx)
			if forkErr != nil {
				return forkErr
			}
			if localBackend == nil {
				// No forked backend for this call (unsupported, or a concurrent
				// reorg): exactly one goroutine proceeds sequentially on the
				// shared backend; the others exit.
				if !seqOnce.CompareAndSwap(0, 1) {
					return nil
				}
				localBackend = oracle.backend
			} else if cleanup != nil {
				defer cleanup()
			}

			for {
				if err := fetchCtx.Err(); err != nil {
					return err
				}
				blockNumber := next.Add(1) - 1
				if blockNumber > lastBlock {
					return nil
				}
				idx := int(blockNumber - oldestBlock)
				if blockResults[idx].hasResult {
					continue
				}

				key, byHash, cacheable := cacheKeyOf(blockNumber)
				if cacheable {
					// Another request may have cached the block since the scan.
					if v, ok := oracle.historyCache.get(key); ok && servesRequest(v) {
						blockResults[idx] = blockResult{processed: v, hasResult: true}
						continue
					}
				}

				// Fetch by the resolved pair to skip a second canonical resolution.
				fees := &blockFees{blockNumber: blockNumber}
				switch {
				case len(rewardPercentiles) != 0:
					if byHash {
						fees.block, fees.err = localBackend.BlockByHashNumber(fetchCtx, key.hash, blockNumber)
					} else {
						fees.block, fees.err = localBackend.BlockByNumber(fetchCtx, rpc.BlockNumber(blockNumber))
					}
					if fees.block != nil && fees.err == nil {
						fees.receipts, fees.err = localBackend.GetReceiptsGasUsed(fetchCtx, fees.block)
						missingGasUsed := fees.err == nil && (fees.receipts == nil || slices.Contains(fees.receipts, nil))
						if missingGasUsed || errors.Is(fees.err, state.ErrPruned) {
							blockResults[idx].missing = true
							continue
						}
					}
				case byHash:
					fees.header, fees.err = localBackend.HeaderByHashNumber(fetchCtx, key.hash, blockNumber)
				default:
					fees.header, fees.err = localBackend.HeaderByNumber(fetchCtx, rpc.BlockNumber(blockNumber))
				}
				if fees.block != nil {
					fees.header = fees.block.Header()
				}
				if fees.err != nil {
					return fees.err
				}

				if fees.header == nil {
					// Missing blocks may be pruned, beyond the current head, or unavailable
					// after a reorg.
					blockResults[idx].missing = true
					continue
				}

				oracle.processBlock(fees, chainconfig)
				if fees.err != nil {
					return fees.err
				}

				blockResults[idx] = blockResult{processed: fees.results, hasResult: true}
				if cacheable {
					oracle.historyCache.add(key, fees.results)
				}
			}
		})
	}
	if err := g.Wait(); err != nil {
		return common.Big0, nil, nil, nil, nil, nil, err
	}

	// Post-processing is serial: all goroutines have finished, no races.
	firstMissing := len(blockResults)
	blobGasUsedRatio := make([]float64, len(blockResults))
	for i := range blockResults {
		r := &blockResults[i]
		if r.missing || !r.hasResult {
			if i < firstMissing {
				firstMissing = i
			}
			continue
		}
		p := &r.processed
		if len(rewardPercentiles) != 0 {
			if p.tips != nil {
				reward[i] = p.rewards(rewardPercentiles)
			} else {
				reward[i] = []hexutil.U256{} // receipts missing: an empty row, not null
			}
		}
		baseFee[i] = p.baseFee
		baseFee[i+1] = p.nextBaseFee
		gasUsedRatio[i] = p.gasUsedRatio
		blobGasUsedRatio[i] = p.blobGasUsedRatio
		blobBaseFee[i] = p.blobBaseFee
		blobBaseFee[i+1] = p.nextBlobBaseFee
	}

	if firstMissing == 0 {
		return common.Big0, nil, nil, nil, nil, nil, nil
	}
	if len(rewardPercentiles) != 0 {
		reward = reward[:firstMissing]
	} else {
		reward = nil
	}
	baseFee, gasUsedRatio = baseFee[:firstMissing+1], gasUsedRatio[:firstMissing]
	blobBaseFee, blobGasUsedRatio = blobBaseFee[:firstMissing+1], blobGasUsedRatio[:firstMissing]
	return new(big.Int).SetUint64(oldestBlock), reward, baseFee, gasUsedRatio, blobBaseFee, blobGasUsedRatio, nil
}
