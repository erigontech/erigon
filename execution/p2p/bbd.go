// Copyright 2025 The Erigon Authors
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

package p2p

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/p2p/p2pcfg"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

var ErrChainLengthExceedsLimit = errors.New("chain length exceeds limit")

type BbdHeaderReader interface {
	HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error)
}

type BackwardBlockDownloader struct {
	logger        log.Logger
	fetcher       Fetcher
	balFetcher    BALFetcher
	chainConfig   *chain.Config
	peerTracker   *PeerTracker
	tmpDir        string
	blockDownload p2pcfg.BlockDownload
}

type BackwardBlockDownloaderOption func(*BackwardBlockDownloader)

func WithBALFetcher(balFetcher BALFetcher) BackwardBlockDownloaderOption {
	return func(bbd *BackwardBlockDownloader) {
		bbd.balFetcher = balFetcher
	}
}

func WithChainConfig(chainConfig *chain.Config) BackwardBlockDownloaderOption {
	return func(bbd *BackwardBlockDownloader) {
		bbd.chainConfig = chainConfig
	}
}

func (bbd *BackwardBlockDownloader) isBogota(time uint64) bool {
	return bbd.chainConfig != nil && bbd.chainConfig.IsBogota(time)
}

func WithBlockDownloadConfig(blockDownload p2pcfg.BlockDownload) BackwardBlockDownloaderOption {
	return func(bbd *BackwardBlockDownloader) {
		bbd.blockDownload = blockDownload
	}
}

func NewBackwardBlockDownloader(
	logger log.Logger,
	fetcher Fetcher,
	peerTracker *PeerTracker,
	tmpDir string,
	opts ...BackwardBlockDownloaderOption,
) *BackwardBlockDownloader {
	bbd := &BackwardBlockDownloader{
		logger:        logger,
		fetcher:       fetcher,
		peerTracker:   peerTracker,
		tmpDir:        tmpDir,
		blockDownload: p2pcfg.DefaultBlockDownload,
	}
	for _, opt := range opts {
		opt(bbd)
	}
	bbd.blockDownload = bbd.blockDownload.WithDefaults()
	return bbd
}

// DownloadBlocksBackwards downloads blocks backwards given a starting block hash. It uses the underlying header reader
// to figure out when a header chain connects with a header that we already have. The backward download can handle
// chain lengths of unlimited size by using an etl for temporarily storing the headers. This is also enabled by a
// paging-like BbdResultFeed, which can be used to return pages of blocks as they get fetched in batches.
//
// There are a number of BbdOption-s that can be passed in to customise the behaviour of the request:
//   - WithPeerId - in case the backward needs to happen from a specific peer only
//     (default: distributes requests across all that have the initial block hash)
//   - WithBlocksBatchSize - controls the size of the block batch that we fetch from all and send to the result feed
//     (default: 500 blocks)
//   - WithChainLengthLimit - terminate the download if the backward header chain goes beyond a certain length.
//     (default: unlimited)
//   - WithChainLengthCurrentHead - optional, can be used in conjunction with WithChainLengthLimit to enable a quick
//     validation of chain length limit breach. With this we can terminate early after fetching the initial header from
//     peers if the fetched header is too far ahead than the current head. This will prevent further batched backward
//     fetches of headers until such a chain length limit is breached.
func (bbd *BackwardBlockDownloader) DownloadBlocksBackwards(
	ctx context.Context,
	hash common.Hash,
	headerReader BbdHeaderReader,
	opts ...BbdOption,
) (BbdResultFeed, error) {
	feed := BbdResultFeed{ch: make(chan BlockBatchResult)}
	go func() {
		defer feed.close()
		err := bbd.fetchBlocksBackwardsByHash(ctx, hash, headerReader, feed, opts...)
		if err != nil {
			feed.consumeErr(ctx, err)
		}
	}()
	return feed, nil
}

func (bbd *BackwardBlockDownloader) fetchBlocksBackwardsByHash(
	ctx context.Context,
	hash common.Hash,
	headerReader BbdHeaderReader,
	feed BbdResultFeed,
	opts ...BbdOption,
) error {
	bbd.logger.Debug("[backward-block-downloader] fetching blocks backwards by hash", "hash", hash)
	// 1. Get all peers
	config := applyBbdOptions(bbd.blockDownload, opts...)
	peers, err := bbd.loadPeers(config)
	if err != nil {
		return err
	}

	// 2. Check which peers have the header to build knowledge about which peers we can use for syncing
	//    and to also terminate early if none of the peers have seen it
	bbd.logger.Info("[backward-block-downloader] downloading initial header from all peers", "hash", hash)
	initialHeader, err := bbd.downloadInitialHeader(ctx, hash, peers, config)
	if err != nil {
		return err
	}

	// 3. Download the header chain backwards in an etl collector until we connect it to a known local header.
	//    Note we fetch headers in batches of min(config.BlocksBatchSize,1024) from 1 peer and send every following
	//    request to the next available peer (in rotating fashion) to distribute the requests across all peers.
	bbd.logger.Info(
		"[backward-block-downloader] downloading header chain backward from initial header",
		"num", initialHeader.Number.Uint64(),
		"hash", initialHeader.Hash(),
	)
	etlSortableBuf := etl.NewSortableBuffer(etl.BufferOptimalSize)
	headerCollector := etl.NewCollector("backward-block-downloader", bbd.tmpDir, etlSortableBuf, bbd.logger)
	defer headerCollector.Close()
	connectionPoint, err := bbd.downloadHeaderChainBackwards(ctx, initialHeader, headerReader, headerCollector, peers, config)
	if err != nil {
		return err
	}

	// 4. Start forward downloading the bodies in batches of config.BlocksBatchSize from the next in-turn peer.
	//    Upon every complete batch we construct the blocks and feed them to the result feed.
	bbd.logger.Info(
		"[backward-block-downloader] starting forward downloading of blocks",
		"count", (initialHeader.Number.Uint64()-connectionPoint.Number.Uint64())+1,
		"fromNum", connectionPoint.Number.Uint64(),
		"fromHash", connectionPoint.Hash(),
		"toNum", initialHeader.Number.Uint64(),
		"toHash", initialHeader.Hash(),
	)
	return bbd.downloadBlocks(ctx, headerCollector, peers, config, feed)
}

func (bbd *BackwardBlockDownloader) loadPeers(config bbdRequestConfig) (peersContext, error) {
	if config.peerId != nil {
		return newPeersContext([]*PeerId{config.peerId}), nil
	}

	peers := bbd.peerTracker.ListPeers()
	if len(peers) == 0 {
		return peersContext{}, errors.New("no peers available")
	}

	return newPeersContext(peers), nil
}

func (bbd *BackwardBlockDownloader) downloadInitialHeader(
	ctx context.Context,
	hash common.Hash,
	peers peersContext,
	config bbdRequestConfig,
) (*types.Header, error) {
	peersHeadersResponses := make([][]*types.Header, len(peers.all))
	eg := errgroup.Group{}
	fetcherOpts := []FetcherOption{
		WithResponseTimeout(config.InitialHeaderFetchTimeout),
		WithMaxRetries(config.InitialHeaderFetchRetries),
	}
	for _, peer := range peers.all {
		eg.Go(func() error {
			peerIndex := peers.peerIdToIndex[*peer]
			resp, err := bbd.fetcher.FetchHeadersBackwards(ctx, hash, 1, peer, fetcherOpts...)
			if err != nil {
				bbd.logger.Trace(
					"[backward-block-downloader] peer does not have initial header",
					"hash", hash,
					"peer", peer,
					"err", err,
				)
				peers.exhaustedPeers[peerIndex] = true
				return nil
			}
			header := resp.Data[0]
			peersHeadersResponses[peerIndex] = []*types.Header{header}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		panic(err) // err not expected since we don't return any errors in the above goroutines
	}
	var header *types.Header
	for _, headers := range peersHeadersResponses {
		if len(headers) > 0 {
			header = headers[0]
			break
		}
	}
	if header == nil {
		return nil, fmt.Errorf("no peers have initial header hash for backward download: %s", hash)
	}
	headerNum := header.Number.Uint64()
	if headerNum == 0 {
		return nil, fmt.Errorf("asked to download hash at num 0: %s", hash)
	}
	currentHead := config.chainLengthCurrentHead
	if currentHead != nil && math.AbsoluteDifference(*currentHead, headerNum) > config.chainLengthLimit {
		return nil, fmt.Errorf(
			"%w: num=%d, hash=%s, currentHead=%d, limit=%d",
			ErrChainLengthExceedsLimit,
			headerNum,
			hash,
			*config.chainLengthCurrentHead,
			config.chainLengthLimit,
		)
	}
	return header, nil
}

func (bbd *BackwardBlockDownloader) downloadHeaderChainBackwards(
	ctx context.Context,
	initialHeader *types.Header,
	headerReader BbdHeaderReader,
	headerCollector *etl.Collector,
	peers peersContext,
	config bbdRequestConfig,
) (*types.Header, error) {
	headerBytes, err := rlp.EncodeToBytes(initialHeader)
	if err != nil {
		return nil, err
	}
	err = headerCollector.Collect(dbutils.HeaderKey(initialHeader.Number.Uint64(), initialHeader.Hash()), headerBytes)
	if err != nil {
		return nil, err
	}

	fetcherOpts := []FetcherOption{
		WithResponseTimeout(config.HeaderChainBatchFetchTimeout),
		WithMaxRetries(config.HeaderChainBatchFetchRetries),
	}
	logProgressTicker := time.NewTicker(30 * time.Second)
	defer logProgressTicker.Stop()
	chainLen := uint64(1)
	var peersRefreshedAt uint64
	rangeOpts := []FetcherOption{
		WithResponseTimeout(config.HeaderChainBatchFetchTimeout),
		WithMaxRetries(0),
		WithoutFailureTracking(),
	}
	fetchCtx, cancelFetches := context.WithCancel(ctx)
	defer cancelFetches()
	inFlight := make(map[uint64]chan headerBatchResult)
	rangeFailed := make(map[PeerId]bool)
	var window int
	initialNum := initialHeader.Number.Uint64()
	var nextRangeTop uint64
	if initialNum > 0 {
		nextRangeTop = initialNum - 1
	}
	lastHeader := initialHeader
	maxHeadersBatchLen := min(config.BlocksBatchSize, eth.MaxHeadersServe)
	var connectionPoint *types.Header
	// the initial header may be the connection point
	h, err := headerReader.HeaderByHash(ctx, initialHeader.Hash())
	if err != nil {
		return nil, err
	}
	if h != nil {
		connectionPoint = initialHeader
	}
	// if not, then continue fetching headers backwards until we find a connecting point
	for connectionPoint == nil && lastHeader.Number.Sign() > 0 {
		if chainLen > config.chainLengthLimit {
			return nil, fmt.Errorf(
				"%w: num=%d, hash=%s, len=%d, limit=%d",
				ErrChainLengthExceedsLimit,
				initialHeader.Number.Uint64(),
				initialHeader.Hash(),
				chainLen,
				config.chainLengthLimit,
			)
		}

		parentHash := lastHeader.ParentHash
		parentNum := lastHeader.Number.Uint64() - 1
		amount := min(parentNum, maxHeadersBatchLen)
		if amount == 0 {
			// can't fetch 0 blocks, just check if the hash matches our genesis and if it does set the connecting point
			h, err := headerReader.HeaderByHash(ctx, parentHash)
			if err != nil {
				return nil, err
			}
			if h != nil {
				connectionPoint = lastHeader
			}
			break
		}

		select {
		case <-logProgressTicker.C:
			progressLogArgs := []any{
				"num", parentNum,
				"hash", parentHash,
				"amount", amount,
			}
			bbd.logger.Info("[backward-block-downloader] progress", progressLogArgs...)
		default:
			if bbd.logger.Enabled(ctx, log.LvlTrace) {
				progressLogArgs := []any{
					"num", parentNum,
					"hash", parentHash,
					"amount", amount,
				}
				bbd.logger.Trace("[backward-block-downloader] fetching headers backward", progressLogArgs...)
			}
		}

		if nextRangeTop > parentNum {
			nextRangeTop = parentNum
		}
		for len(inFlight) < window && nextRangeTop > 0 && initialNum-nextRangeTop <= config.chainLengthLimit {
			rangePeer, ok := peers.nextAvailablePeerNotIn(rangeFailed)
			if !ok {
				break
			}
			top := nextRangeTop
			n := min(top, maxHeadersBatchLen)
			launchedAt := peersRefreshedAt
			result := make(chan headerBatchResult, 1)
			inFlight[top] = result
			nextRangeTop -= n
			go func() {
				rangeCtx, cancel := context.WithTimeout(fetchCtx, config.HeaderChainBatchFetchTimeout)
				defer cancel()
				resp, err := bbd.fetcher.FetchHeaders(rangeCtx, top-n+1, top+1, &rangePeer, rangeOpts...)
				result <- headerBatchResult{headers: resp.Data, peerId: rangePeer, err: err, peersRefreshedAt: launchedAt}
			}()
		}

		var headers []*types.Header
		if result, ok := inFlight[parentNum]; ok {
			delete(inFlight, parentNum)
			var res headerBatchResult
			select {
			case res = <-result:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if res.err == nil && len(res.headers) > 0 && res.headers[len(res.headers)-1].Hash() == parentHash {
				headers = res.headers
			} else {
				bbd.logger.Debug(
					"[backward-block-downloader] headers range by number does not link to the walk",
					"num", parentNum,
					"hash", parentHash,
					"peerId", res.peerId.String(),
					"err", res.err,
				)
				if res.peersRefreshedAt == peersRefreshedAt {
					rangeFailed[res.peerId] = true
				}
			}
		}
		if headers == nil {
			peerId, err := peers.nextAvailablePeer()
			if err != nil && config.peerId == nil && chainLen > peersRefreshedAt {
				if connected := bbd.peerTracker.ListPeers(); len(connected) > 0 {
					peersRefreshedAt = chainLen
					peers = newPeersContext(connected)
					clear(rangeFailed)
					peerId, err = peers.nextAvailablePeer()
				}
			}
			if err != nil {
				return nil, fmt.Errorf(
					"no peers available before reaching connection point num=%d, hash=%s: %w",
					parentNum,
					parentHash,
					err,
				)
			}

			peerIndex := peers.peerIdToIndex[peerId]
			resp, err := bbd.fetcher.FetchHeadersBackwards(ctx, parentHash, amount, &peerId, fetcherOpts...)
			if err != nil {
				bbd.logger.Debug(
					"[backward-block-downloader] could not fetch headers batch from peer",
					"num", parentNum,
					"hash", parentHash,
					"amount", amount,
					"peerId", peerId.String(),
					"err", err,
				)
				peers.exhaustedPeers[peerIndex] = true
				continue
			}
			headers = resp.Data
		}
		window = min(max(2*window, 1), config.MaxParallelHeaderDownloads)

		// collect the headers batch into the etl and check for a connecting point
		for _, header := range slices.Backward(headers) {
			headerNum := header.Number.Uint64()
			if headerNum == 0 {
				break
			}
			headerBytes, err = rlp.EncodeToBytes(header)
			if err != nil {
				return nil, err
			}
			err = headerCollector.Collect(dbutils.HeaderKey(headerNum, header.Hash()), headerBytes)
			if err != nil {
				return nil, err
			}
			chainLen++
			lastHeader = header
			h, err := headerReader.HeaderByHash(ctx, header.ParentHash)
			if err != nil {
				return nil, err
			}
			if h != nil {
				connectionPoint = header
				break
			}
		}
	}
	if connectionPoint == nil {
		return nil, fmt.Errorf("connection point not found: num=%d, hash=%s", initialHeader.Number.Uint64(), initialHeader.Hash())
	}
	return connectionPoint, nil
}

func (bbd *BackwardBlockDownloader) downloadBlocks(
	ctx context.Context,
	headerCollector *etl.Collector,
	peers peersContext,
	config bbdRequestConfig,
	feed BbdResultFeed,
) error {
	logProgressTicker := time.NewTicker(30 * time.Second)
	defer logProgressTicker.Stop()
	headers := make([]*types.Header, 0, min(config.BlocksBatchSize, eth.MaxHeadersServe))
	headerCollectorLoadFunc := func(k, v []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
		var header types.Header
		err := rlp.DecodeBytes(v, &header)
		if err != nil {
			return err
		}
		headers = append(headers, &header)
		if uint64(len(headers)) < config.BlocksBatchSize {
			return nil // keep accumulating headers
		}
		// we've accumulated enough headers in the batch - time to fetch them from peers and send to the result feed
		err = bbd.downloadBlocksForHeaders(ctx, headers, peers, config, logProgressTicker, feed)
		if err != nil {
			return err
		}
		headers = headers[:0]
		return nil
	}
	err := headerCollector.Load(nil, "", headerCollectorLoadFunc, etl.TransformArgs{Quit: ctx.Done()})
	if err != nil {
		return err
	}
	if len(headers) == 0 {
		return nil
	}
	// make sure to download blocks for the remaining incomplete header batch after the etl collector has been loaded
	return bbd.downloadBlocksForHeaders(ctx, headers, peers, config, logProgressTicker, feed)
}

// downloadBlocksForHeaders downloads the bodies for the corresponding headers in parallel across all available peers
// and constructs the corresponding blocks which get fed to the result feed.
func (bbd *BackwardBlockDownloader) downloadBlocksForHeaders(
	ctx context.Context,
	headers []*types.Header,
	peers peersContext,
	config bbdRequestConfig,
	logProgressTicker *time.Ticker,
	feed BbdResultFeed,
) error {
	// Refresh the peer view for each window: a span download runs for hours,
	// during which peers connect and drop. The tracker's block-range knowledge
	// (fed by header/body fetch failures) keeps peers known to miss this
	// window's blocks out of rotation, replacing the have-ness the one-shot
	// header-phase exhaustion used to encode. A pinned-peer request keeps its
	// single-peer context.
	if config.peerId == nil {
		current := bbd.peerTracker.ListPeersMayHaveBlockNum(headers[len(headers)-1].Number.Uint64())
		if len(current) == 0 {
			current = bbd.peerTracker.ListPeers()
		}
		if len(current) == 0 {
			return errors.New("no peers available")
		}
		peers = newPeersContext(current)
	}
	// split the headers into batches
	neededPeers := min(len(headers), config.MaxParallelBodyDownloads)
	availablePeers, err := peers.nextAvailablePeers(neededPeers)
	if err != nil {
		return err
	}
	batchSize := (len(headers) + len(availablePeers) - 1) / len(availablePeers)
	batchesCount := (len(headers) + batchSize - 1) / batchSize
	progressLogArgs := []any{
		"fromNum", headers[0].Number.Uint64(),
		"fromHash", headers[0].Hash(),
		"toNum", headers[len(headers)-1].Number.Uint64(),
		"toHash", headers[len(headers)-1].Hash(),
		"numHeaders", len(headers),
		"neededPeers", neededPeers,
		"availablePeers", len(availablePeers),
		"batchSize", batchSize,
		"batchesCount", batchesCount,
	}
	select {
	case <-logProgressTicker.C:
		bbd.logger.Info("[backward-block-downloader] downloading blocks for headers batch periodic progress", progressLogArgs...)
	default:
		bbd.logger.Trace("[backward-block-downloader] downloading blocks for headers batch", progressLogArgs...)
	}
	headerBatches := make([][]*types.Header, batchesCount)
	for i := range headerBatches {
		headerStartIndex := i * batchSize
		headerEndIndex := min(headerStartIndex+batchSize, len(headers))
		headerBatches[i] = headers[headerStartIndex:headerEndIndex]
	}

	// download from available peers until all batches are downloaded
	type batchAssignment struct {
		peerId     PeerId
		batchIndex int
	}
	batchAssignments := make([]batchAssignment, 0, len(headerBatches))
	bodyBatches := make([][]*types.Body, len(availablePeers))
	balBatches := make([]map[common.Hash]*types.BlockAccessListSidecar, len(availablePeers))
	pendingBatches := true
	attempts := 1
	var maxRetries uint64
	lastResort := false
	for pendingBatches {
		// assign remaining batches to available peers
		var peerIndex int
		batchAssignments = batchAssignments[:0]
		for batchIndex := range headerBatches {
			if bodyBatches[batchIndex] != nil {
				continue // already fetched
			}
			if peerIndex == len(availablePeers) {
				break
			}
			batchAssignments = append(batchAssignments, batchAssignment{
				peerId:     availablePeers[peerIndex],
				batchIndex: batchIndex,
			})
			peerIndex++
		}
		eg := errgroup.Group{}
		badBALPeers := make([][]PeerId, len(batchAssignments))
		for i, assignment := range batchAssignments {
			peerId := assignment.peerId
			batchIndex := assignment.batchIndex
			headerBatch := headerBatches[batchIndex]
			bbd.logger.Trace(
				"[backward-block-downloader] fetching bodies for headerBatch",
				"attempt", attempts,
				"fromNum", headerBatch[0].Number.Uint64(),
				"fromHash", headerBatch[0].Hash(),
				"toNum", headerBatch[len(headerBatch)-1].Number.Uint64(),
				"toHash", headerBatch[len(headerBatch)-1].Hash(),
				"peerId", peerId.String(),
			)

			eg.Go(func() error {
				var (
					bodiesResponse FetcherResponse[[]*types.Body]
					balsResponse   map[common.Hash]*types.BlockAccessListSidecar
					balReqs        []BALRequest
				)
				balPrimary := peerId
				batchEg, batchCtx := errgroup.WithContext(ctx)
				batchEg.Go(func() error {
					var err error
					bodiesResponse, err = bbd.fetcher.FetchBodies(batchCtx, headerBatch, &peerId, WithResponseTimeout(config.BodiesBatchFetchTimeout), WithMaxRetries(maxRetries))
					return err
				})
				if bbd.balFetcher != nil {
					balReqs = balRequestsForHeaders(headerBatch, bbd.isBogota)
					// Bodies stream from peerId concurrently; lead the BAL fetch
					// with a different peer so the two do not serialize on one link.
					balPeers := peers.peersExcept(peerId)
					if len(balPeers) > 0 {
						lead := batchIndex % len(balPeers)
						balPrimary = balPeers[lead]
						balPeers = append(balPeers[:lead], balPeers[lead+1:]...)
						balPeers = append(balPeers, peerId)
					}
					batchEg.Go(func() error {
						balsResponse, badBALPeers[i] = bbd.balFetcher.Fetch(batchCtx, balReqs, &balPrimary, balPeers, config.BALsBatchFetchTimeout, config.BALsRequestTimeout)
						return nil
					})
				}
				err := batchEg.Wait()
				if err != nil {
					bbd.logger.Debug(
						"[backward-block-downloader] could not fetch bodies batch",
						"fromNum", headerBatch[0].Number.Uint64(),
						"fromHash", headerBatch[0].Hash(),
						"toNum", headerBatch[len(headerBatch)-1].Number.Uint64(),
						"toHash", headerBatch[len(headerBatch)-1].Hash(),
						"peerId", peerId.String(),
						"err", err,
					)
					return nil
				}

				if bbd.balFetcher != nil {
					if want := len(balReqs); len(balsResponse) < want {
						bbd.logger.Debug(
							"[backward-block-downloader] BALs download miss for batch",
							"fromNum", headerBatch[0].Number.Uint64(),
							"toNum", headerBatch[len(headerBatch)-1].Number.Uint64(),
							"got", len(balsResponse),
							"want", want,
							"bodyPeerId", peerId.String(),
							"balLeadPeerId", balPrimary.String(),
						)
					}
				}
				bodyBatches[batchIndex] = bodiesResponse.Data
				if len(balsResponse) > 0 {
					balBatches[batchIndex] = balsResponse
					bbd.logger.Trace(
						"[backward-block-downloader] fetched BALs for batch",
						"fromNum", headerBatch[0].Number.Uint64(),
						"fromHash", headerBatch[0].Hash(),
						"toNum", headerBatch[len(headerBatch)-1].Number.Uint64(),
						"toHash", headerBatch[len(headerBatch)-1].Hash(),
						"got", len(balsResponse),
					)
				}
				return nil
			})
		}
		err := eg.Wait()
		if err != nil {
			panic(err) // workers do not return errs
		}
		if bbd.balFetcher != nil {
			bad := slices.Concat(badBALPeers...)
			slices.SortFunc(bad, func(a, b PeerId) int { return bytes.Compare(a[:], b[:]) })
			penaltyCtx, cancel := context.WithTimeout(ctx, config.BALsRequestTimeout)
			bbd.balFetcher.Penalize(penaltyCtx, slices.Compact(bad))
			cancel()
		}
		// mark peers as exhausted for those that had unsuccessful fetches
		for _, assignment := range batchAssignments {
			if bodyBatches[assignment.batchIndex] == nil {
				peers.exhaustedPeers[peers.peerIdToIndex[assignment.peerId]] = true
			}
		}
		var incompleteBatches int
		for batchIndex := range headerBatches {
			if bodyBatches[batchIndex] == nil {
				incompleteBatches++
			}
		}
		if incompleteBatches > 0 {
			attempts++
			// recalculate the available peers as some have become exhausted
			availablePeers, err = peers.nextAvailablePeers(incompleteBatches)
			if err != nil && !lastResort {
				lastResort = true
				clear(peers.exhaustedPeers)
				if config.peerId == nil {
					if connected := bbd.peerTracker.ListPeers(); len(connected) > 0 {
						peers = newPeersContext(connected)
					}
				}
				maxRetries = config.BodiesBatchFetchRetries
				availablePeers, err = peers.nextAvailablePeers(incompleteBatches)
			}
			if err != nil {
				return err
			}
		} else {
			pendingBatches = false
		}
	}

	blocks := make([]*types.Block, 0, len(headers))
	for batchIndex, bodyBatch := range bodyBatches {
		balMap := balBatches[batchIndex]
		for i, body := range bodyBatch {
			header := headerBatches[batchIndex][i]
			bal := balMap[header.Hash()]
			if bal != nil && bal.ValidateForBlock(header.GasLimit, len(body.Transactions), bbd.isBogota(header.Time)) != nil {
				bal = nil
			}
			if bal == nil && header.HasBAL() && !header.HasNonEmptyBAL() {
				bal = types.NewBlockAccessListSidecar(types.BlockAccessList{})
			}
			blocks = append(blocks, types.NewBlockFromNetwork(header, body, bal))
		}
	}

	err = feed.consumeData(ctx, blocks)
	if err != nil {
		return fmt.Errorf("result feed could not consume blocks batch: %w", err)
	}

	return nil
}

func balRequestsForHeaders(headers []*types.Header, isBogota func(time uint64) bool) []BALRequest {
	reqs := make([]BALRequest, 0, len(headers))
	for _, header := range headers {
		if !header.HasNonEmptyBAL() {
			continue
		}
		reqs = append(reqs, BALRequest{
			Hash:         header.Hash(),
			Number:       header.Number.Uint64(),
			GasLimit:     header.GasLimit,
			Bogota:       isBogota(header.Time),
			ExpectedHash: *header.BlockAccessListHash,
		})
	}
	return reqs
}

func newPeersContext(peers []*PeerId) peersContext {
	peerIdToIndex := make(map[PeerId]int, len(peers))
	peerIndexToId := make(map[int]PeerId, len(peers))
	for i, peer := range peers {
		peerIdToIndex[*peer] = i
		peerIndexToId[i] = *peer
	}
	return peersContext{
		all:            peers,
		peerIdToIndex:  peerIdToIndex,
		peerIndexToId:  peerIndexToId,
		exhaustedPeers: make([]bool, len(peers)),
	}
}

type headerBatchResult struct {
	headers          []*types.Header
	peerId           PeerId
	err              error
	peersRefreshedAt uint64
}

type peersContext struct {
	all              []*PeerId
	peerIdToIndex    map[PeerId]int
	peerIndexToId    map[int]PeerId
	exhaustedPeers   []bool
	currentPeerIndex int
}

func (pc *peersContext) nextAvailablePeer() (PeerId, error) {
	var iterations int
	for pc.exhaustedPeers[pc.currentPeerIndex] {
		pc.incrementCurrentPeerIndex()
		if iterations == len(pc.exhaustedPeers) {
			return PeerId{}, errors.New("all peers exhausted")
		}
		iterations++
	}
	peer := pc.peerIndexToId[pc.currentPeerIndex]
	pc.incrementCurrentPeerIndex()
	return peer, nil
}

func (pc *peersContext) nextAvailablePeerNotIn(skip map[PeerId]bool) (PeerId, bool) {
	for range pc.all {
		peer, err := pc.nextAvailablePeer()
		if err != nil {
			return PeerId{}, false
		}
		if !skip[peer] {
			return peer, true
		}
	}
	return PeerId{}, false
}

func (pc *peersContext) nextAvailablePeers(n int) ([]PeerId, error) {
	peers := make([]PeerId, 0, n)
	unique := make(map[PeerId]struct{}, n)
	for len(peers) < n {
		pid, err := pc.nextAvailablePeer()
		if err != nil {
			return nil, err
		}
		if _, ok := unique[pid]; ok {
			break // we've done a full rotation across all available peers
		}
		unique[pid] = struct{}{}
		peers = append(peers, pid)
	}
	return peers, nil
}

func (pc *peersContext) incrementCurrentPeerIndex() {
	pc.currentPeerIndex++
	pc.currentPeerIndex %= len(pc.exhaustedPeers)
}

func (pc *peersContext) peersExcept(peerId PeerId) []PeerId {
	out := make([]PeerId, 0, len(pc.all))
	for _, p := range pc.all {
		if *p != peerId {
			out = append(out, *p)
		}
	}
	return out
}
