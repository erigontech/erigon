// Copyright 2026 The Erigon Authors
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
	"fmt"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/lru"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/p2p/p2pcfg"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

func newTestBadHeadersDownloader() *EngineBlockDownloader {
	return &EngineBlockDownloader{badHeaders: lru.NewCache[common.Hash, BadHeaderEntry](16)}
}

func TestBadHeader_RoundTripWithValidationErr(t *testing.T) {
	e := newTestBadHeadersDownloader()

	badHash := common.HexToHash("0xdead")
	lastValid := common.HexToHash("0xbeef")
	const errStr = "max initcode size exceeded"

	_, bad := e.BadHeader(badHash)
	require.False(t, bad)

	e.ReportBadHeader(badHash, &lastValid, errStr)

	entry, bad := e.BadHeader(badHash)
	require.True(t, bad)
	require.Equal(t, &lastValid, entry.ancestor.latestValidHash())
	require.Equal(t, errStr, entry.ValidationErr)
}

func TestBadHeader_MissDoesNotAllocate(t *testing.T) {
	e := newTestBadHeadersDownloader()
	require.Zero(t, testing.AllocsPerRun(100, func() {
		e.BadHeader(common.Hash{1})
	}))
}

func TestBadHeader_EmptyValidationErrPreserved(t *testing.T) {
	e := newTestBadHeadersDownloader()

	badHash := common.HexToHash("0xdead")
	lastValid := common.HexToHash("0xbeef")

	e.ReportBadHeader(badHash, &lastValid, "")

	entry, bad := e.BadHeader(badHash)
	require.True(t, bad)
	require.Equal(t, &lastValid, entry.ancestor.latestValidHash())
	require.Empty(t, entry.ValidationErr)
}

func TestBadHeader_LaterReportOverridesValidationErr(t *testing.T) {
	e := newTestBadHeadersDownloader()

	badHash := common.HexToHash("0xdead")
	lastValid := common.HexToHash("0xbeef")

	e.ReportBadHeader(badHash, &lastValid, "first reason")
	e.ReportBadHeader(badHash, nil, "second reason")

	entry, bad := e.BadHeader(badHash)
	require.True(t, bad)
	require.Equal(t, &lastValid, entry.ancestor.latestValidHash())
	require.Equal(t, "second reason", entry.ValidationErr)

	unencoded := ValidAncestor{hash: common.HexToHash("0xcafe")}
	require.Equal(t, &lastValid, e.ReportBadHeaderWithParent(badHash, common.Hash{}, unencoded, "second reason"))
}

func TestValidAncestorBeyondFullBadHeaderCache(t *testing.T) {
	genesis := &types.Genesis{Config: chain.AllProtocolChanges, Difficulty: uint256.NewInt(1)}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
	e := NewEngineBlockDownloader(t.Context(), m.Log, m.ExecModule, nil, nil, m.ChainConfig, ethconfig.Sync{}, nil)
	parent := m.Genesis.Hash()
	for i := range execmodule.BadHeaderCacheSize {
		header := &types.Header{ParentHash: parent, Number: *uint256.NewInt(uint64(i + 1))}
		hash := header.Hash()
		e.ReportBadHeaderWithParent(hash, parent, ValidAncestor{}, "invalid block")
		parent = hash
	}

	ancestor, err := e.ValidAncestorForBadPayload(t.Context(), BadHeaderEntry{}, parent)
	require.NoError(t, err)
	require.Equal(t, new(common.Hash), ancestor.latestValidHash(), "proof-of-work genesis")
}

func TestNewPayloadGapExceedsLimit(t *testing.T) {
	tests := []struct {
		name        string
		currentHead uint64
		missingNum  uint64
		limit       uint64
		want        bool
	}{
		{"behind by more than limit", 100, 500, 96, true},
		{"ahead by more than limit", 500, 100, 96, true},
		{"behind by exact limit", 100, 196, 96, false},
		{"behind by one over limit", 100, 197, 96, true},
		{"ahead by exact limit", 196, 100, 96, false},
		{"ahead by one over limit", 197, 100, 96, true},
		{"same block", 100, 100, 96, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, newPayloadGapExceedsLimit(tt.currentHead, tt.missingNum, tt.limit))
		})
	}
}

// domainAheadExecStub answers like an execution module whose state files run
// ahead of its TxNums index.
type domainAheadExecStub struct {
	execmodule.ExecutionModule
	fcuStatus  execmodule.ExecutionStatus
	checkpoint *types.Header
	validated  *types.Header
	rejected   *execmodule.RejectedHeaders
	fromCache  bool
	headerErr  error
	fcuCalls   int
}

func (*domainAheadExecStub) ValidateChain(context.Context, *types.Block) (execmodule.ValidationResult, error) {
	return execmodule.ValidationResult{ValidationStatus: execmodule.ExecutionStatusTooFarAway}, nil
}

func (s *domainAheadExecStub) UpdateForkChoice(_ context.Context, _, _, _ common.Hash, reportRejected ...func(execmodule.ForkChoiceResult)) (execmodule.ForkChoiceResult, error) {
	s.fcuCalls++
	result := execmodule.ForkChoiceResult{Status: s.fcuStatus, ValidationError: "domain ahead of blocks", RejectedHeaders: s.rejected}
	if s.checkpoint != nil {
		result.LatestValidHash = s.checkpoint.Hash()
	}
	if s.rejected != nil && !s.fromCache {
		for _, report := range reportRejected {
			report(result)
		}
	}
	return result, nil
}

func (s *domainAheadExecStub) IsCanonicalHash(_ context.Context, hash common.Hash) (bool, error) {
	return s.checkpoint != nil && hash == s.checkpoint.Hash(), nil
}

func (s *domainAheadExecStub) IsValidated(hash common.Hash) bool {
	return s.validated != nil && hash == s.validated.Hash()
}

func (s *domainAheadExecStub) GetHeader(_ context.Context, hash *common.Hash, _ *uint64) (*types.Header, error) {
	if s.headerErr != nil {
		return nil, s.headerErr
	}
	for _, header := range []*types.Header{s.checkpoint, s.validated} {
		if hash != nil && header != nil && *hash == header.Hash() {
			return header, nil
		}
	}
	return nil, nil
}

// A domain-ahead fork choice has already stored the batch's canonical markers
// and TxNums, so the download must go on instead of dropping the run.
func TestExecDownloadedBatch_DomainAheadOfBlocksKeepsDownloading(t *testing.T) {
	e := newTestBadHeadersDownloader()
	e.logger = testlog.Logger(t, log.LvlCrit)
	exec := &domainAheadExecStub{fcuStatus: execmodule.ExecutionStatusTooFarAway}
	e.chainRW = chainreader.NewChainReaderEth1(nil, exec, 0)
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(5000)}, nil)
	require.NoError(t, e.execDownloadedBatch(t.Context(), block, block.Hash()))
	require.Equal(t, 1, exec.fcuCalls)
}

func TestExecDownloadedBatch_RejectedForkChoiceFails(t *testing.T) {
	for _, status := range []execmodule.ExecutionStatus{execmodule.ExecutionStatusBusy, execmodule.ExecutionStatusBadBlock} {
		t.Run(status.String(), func(t *testing.T) {
			e := newTestBadHeadersDownloader()
			e.logger = testlog.Logger(t, log.LvlCrit)
			exec := &domainAheadExecStub{fcuStatus: status}
			e.chainRW = chainreader.NewChainReaderEth1(nil, exec, 0)
			block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(5000)}, nil)
			require.Error(t, e.execDownloadedBatch(t.Context(), block, block.Hash()))
			require.Equal(t, 1, exec.fcuCalls)
		})
	}
}

// The download target shares the rejected batch tip's latest valid ancestor,
// whether it is the tip or a descendant. A checkpoint older than the tip's parent
// can still match the failed header's parent. With a checkpoint farther back,
// the downloader needs other evidence to confirm that parent.
func TestExecDownloadedBatch_BadBlockForkChoiceMarksBatchBad(t *testing.T) {
	older := &types.Header{Number: *uint256.NewInt(4998)}
	posParent := &types.Header{Number: *uint256.NewInt(4999), ParentHash: older.Hash()}
	powParent := &types.Header{Number: *uint256.NewInt(4999), Difficulty: *uint256.NewInt(1)}
	posHash := posParent.Hash()
	batchTip := &types.Header{Number: *uint256.NewInt(5000), ParentHash: posHash}
	for _, tc := range []struct {
		name       string
		parentHash common.Hash
		checkpoint *types.Header
		validated  *types.Header
		validLater *types.Header
		rejected   *types.Header
		fromCache  bool
		requestTip bool
		lookupErr  error
		wantLatest *common.Hash
	}{
		{name: "proof of stake parent", parentHash: posHash, checkpoint: posParent, wantLatest: &posHash},
		{name: "proof of work parent", parentHash: powParent.Hash(), checkpoint: powParent, wantLatest: new(common.Hash)},
		{name: "older checkpoint", parentHash: posHash, checkpoint: older},
		{name: "validated parent with older checkpoint", parentHash: posHash, checkpoint: older, validated: posParent, wantLatest: &posHash},
		{name: "confirmed parent of rejected header", parentHash: posHash, checkpoint: older, rejected: posParent, wantLatest: new(older.Hash())},
		{name: "purged branch", parentHash: posHash, checkpoint: older, rejected: posParent, fromCache: true, wantLatest: new(older.Hash())},
		{name: "parent validated after purge", parentHash: posHash, rejected: posParent, fromCache: true, validLater: older},
		{name: "batch tip's parent validated after purge", parentHash: posHash, rejected: batchTip, fromCache: true, validLater: posParent},
		{name: "download target is the rejected tip", parentHash: posHash, rejected: batchTip, fromCache: true, requestTip: true, validLater: posParent},
		{name: "validated parent of rejected header", parentHash: posHash, validated: older, rejected: posParent, wantLatest: new(older.Hash())},
		{name: "checkpoint outside rejected branch", parentHash: posHash, checkpoint: powParent, rejected: posParent},
		{name: "parent lookup failed", parentHash: posHash, checkpoint: posParent, lookupErr: context.Canceled, wantLatest: &posHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestBadHeadersDownloader()
			e.logger = testlog.Logger(t, log.LvlCrit)
			exec := &domainAheadExecStub{
				fcuStatus:  execmodule.ExecutionStatusBadBlock,
				checkpoint: tc.checkpoint,
				validated:  tc.validated,
				fromCache:  tc.fromCache,
				headerErr:  tc.lookupErr,
			}
			e.chainRW = chainreader.NewChainReaderEth1(nil, exec, 0)
			block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(5000), ParentHash: tc.parentHash}, nil)
			requested := common.Hash{0x02}
			if tc.requestTip {
				requested = block.Hash()
			}
			badHashes := []common.Hash{requested, block.Hash()}
			if tc.rejected != nil {
				failedHash := tc.rejected.Hash()
				var reportedHashes []common.Hash
				if tc.fromCache {
					reportedHashes = []common.Hash{failedHash}
				} else {
					reportedHashes = []common.Hash{block.Hash(), failedHash}
				}
				exec.rejected = &execmodule.RejectedHeaders{Hashes: reportedHashes, ParentHash: tc.rejected.ParentHash}
				badHashes = append(badHashes, failedHash)
			}

			err := e.execDownloadedBatch(t.Context(), block, requested)
			if tc.lookupErr != nil {
				require.ErrorIs(t, err, tc.lookupErr)
			} else {
				require.ErrorContains(t, err, "bad block when updating fork choice")
			}
			exec.headerErr = nil
			for _, hash := range badHashes {
				entry, bad := e.BadHeader(hash)
				require.True(t, bad, hash)
				require.Equal(t, "domain ahead of blocks", entry.ValidationErr)
				if tc.lookupErr != nil {
					require.Nil(t, entry.ancestor.latestValidHash(), hash)
				} else {
					require.Equal(t, tc.wantLatest, entry.ancestor.latestValidHash(), hash)
				}

				ancestor, err := e.ValidAncestorForBadPayload(t.Context(), entry, common.Hash{})
				require.NoError(t, err)
				require.Equal(t, tc.wantLatest, ancestor.latestValidHash(), hash)
			}
			if parent := tc.validLater; parent != nil {
				exec.validated = parent
				for _, hash := range badHashes {
					entry, _ := e.BadHeader(hash)
					ancestor, err := e.ValidAncestorForBadPayload(t.Context(), entry, common.Hash{})
					require.NoError(t, err)
					require.Equal(t, new(parent.Hash()), ancestor.latestValidHash(), hash)
				}
			}
		})
	}
}

type sizeCheckingExecutionModule struct {
	execmodule.ExecutionModule
	config    *chain.Config
	genesis   *types.Header
	insertErr error
}

func (s *sizeCheckingExecutionModule) InsertBlocks(_ context.Context, blocks []*types.Block) (execmodule.ExecutionStatus, error) {
	if s.insertErr != nil {
		return 0, s.insertErr
	}
	for _, block := range blocks {
		rawBlock := types.RawBlock{Header: block.HeaderNoCopy(), Body: block.RawBody()}
		if err := rawBlock.ValidateMaxRlpSize(s.config); err != nil {
			return 0, fmt.Errorf("insert blocks: %w", err)
		}
	}
	return execmodule.ExecutionStatusSuccess, nil
}

func (s *sizeCheckingExecutionModule) CurrentHeader(context.Context) (*types.Header, error) {
	return s.genesis, nil
}

type downloadBlockReader struct {
	dbservices.FullBlockReader
	genesis *types.Header
}

func (r downloadBlockReader) HeaderByHash(_ context.Context, _ kv.Getter, hash common.Hash) (*types.Header, error) {
	if hash == r.genesis.Hash() {
		return r.genesis, nil
	}
	return nil, nil
}

type downloadChainFetcher struct {
	p2p.Fetcher
	blocks []*types.Block
}

func (f downloadChainFetcher) FetchHeadersBackwards(_ context.Context, hash common.Hash, amount uint64, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	for i, candidate := range f.blocks {
		if candidate.Hash() == hash {
			headers := make([]*types.Header, 0, amount)
			for _, block := range f.blocks[max(0, i-int(amount)+1) : i+1] {
				headers = append(headers, block.HeaderNoCopy())
			}
			return p2p.FetcherResponse[[]*types.Header]{Data: headers}, nil
		}
	}
	return p2p.FetcherResponse[[]*types.Header]{}, fmt.Errorf("unknown header %s", hash)
}

func (f downloadChainFetcher) FetchBodies(_ context.Context, headers []*types.Header, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error) {
	bodies := make([]*types.Body, len(headers))
	for i, header := range headers {
		bodies[i] = f.blocks[header.Number.Uint64()].Body()
	}
	return p2p.FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

func newSizeCheckingDownloader(t *testing.T, config *chain.Config, blocks []*types.Block, insertErr error) *EngineBlockDownloader {
	t.Helper()
	logger := testlog.Logger(t, log.LvlCrit)
	tracker := p2p.NewPeerTracker(logger, nil)
	tracker.PeerConnected(p2p.PeerIdFromUint64(1))
	bbd := p2p.NewBackwardBlockDownloader(logger, downloadChainFetcher{blocks: blocks}, tracker, t.TempDir())
	genesis := blocks[0].HeaderNoCopy()
	exec := &sizeCheckingExecutionModule{config: config, genesis: genesis, insertErr: insertErr}
	return NewEngineBlockDownloader(
		t.Context(), logger, exec, downloadBlockReader{genesis: genesis}, mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		config, ethconfig.Sync{LoopBlockLimit: 500, MaxReorgDepth: 96}, bbd,
	)
}

func oversizedTransactions() []types.Transaction {
	return []types.Transaction{types.NewTransaction(0, common.Address{1}, uint256.NewInt(0), 21_000, uint256.NewInt(1), make([]byte, params.MaxRlpBlockSize))}
}

func downloadTestChain(blockTxns ...[]types.Transaction) []*types.Block {
	blocks := []*types.Block{types.NewBlockWithHeader(&types.Header{}, nil)}
	for i, txns := range blockTxns {
		number := uint64(i + 1)
		blocks = append(blocks, types.NewBlock(&types.Header{
			Number: *uint256.NewInt(number), ParentHash: blocks[i].Hash(), Time: number,
		}, txns, nil, nil, nil, nil))
	}
	return blocks
}

func TestDownloadOversizedBlockMarksBadChain(t *testing.T) {
	config := &chain.Config{OsakaTime: common.NewUint64(2)}
	largeTxns := oversizedTransactions()
	blocks := downloadTestChain(largeTxns, largeTxns, nil, nil)
	for _, trigger := range []Trigger{NewPayloadTrigger, FcuTrigger, SegmentRecoveryTrigger} {
		t.Run(trigger.String(), func(t *testing.T) {
			e := newSizeCheckingDownloader(t, config, blocks, nil)
			req := BackwardDownloadRequest{MissingHash: blocks[3].Hash(), Trigger: trigger}
			badBlocks := blocks[2:4]
			if trigger != FcuTrigger {
				req.ValidateChainTip = blocks[4]
				badBlocks = blocks[2:]
			}
			err := e.processReq(t.Context(), req)
			require.ErrorIs(t, err, types.ErrBlockExceedsMaxRlpSize)
			for _, block := range badBlocks {
				entry, bad := e.BadHeader(block.Hash())
				require.True(t, bad, "block %d", block.NumberU64())
				require.Nil(t, entry.ancestor.latestValidHash())
				require.Contains(t, entry.ValidationErr, types.ErrBlockExceedsMaxRlpSize.Error())
			}
			for _, block := range blocks[:2] {
				_, bad := e.BadHeader(block.Hash())
				require.False(t, bad, "block %d", block.NumberU64())
			}
		})
	}
}

func TestDownloadOversizedChainTipMarksOnlyTipBad(t *testing.T) {
	config := &chain.Config{OsakaTime: common.NewUint64(0)}
	blocks := downloadTestChain(nil, oversizedTransactions())
	parent, tip := blocks[1], blocks[2]
	e := newSizeCheckingDownloader(t, config, blocks, nil)
	err := e.processReq(t.Context(), BackwardDownloadRequest{
		MissingHash: parent.Hash(), Trigger: NewPayloadTrigger, ValidateChainTip: tip,
	})
	require.ErrorIs(t, err, types.ErrBlockExceedsMaxRlpSize)
	entry, bad := e.BadHeader(tip.Hash())
	require.True(t, bad)
	require.Nil(t, entry.ancestor.latestValidHash())
	require.Contains(t, entry.ValidationErr, types.ErrBlockExceedsMaxRlpSize.Error())
	_, bad = e.BadHeader(parent.Hash())
	require.False(t, bad)
}

func TestDownloadInsertErrorDoesNotMarkChainBad(t *testing.T) {
	config := &chain.Config{OsakaTime: common.NewUint64(0)}
	blocks := downloadTestChain(nil, nil)
	parent, tip := blocks[1], blocks[2]
	e := newSizeCheckingDownloader(t, config, blocks, context.DeadlineExceeded)
	err := e.processReq(t.Context(), BackwardDownloadRequest{
		MissingHash: parent.Hash(), Trigger: NewPayloadTrigger, ValidateChainTip: tip,
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, e.badHeaders.Len())
}

func TestDownloadUsesDefaultBlocksBatchSize(t *testing.T) {
	config := &chain.Config{}
	blocks := downloadTestChain(nil, nil)
	e := newSizeCheckingDownloader(t, config, blocks, context.Canceled)
	err := e.processReq(t.Context(), BackwardDownloadRequest{MissingHash: blocks[len(blocks)-1].Hash(), Trigger: FcuTrigger})
	require.ErrorIs(t, err, context.Canceled)
}

type batchRecordingFetcher struct {
	downloadChainFetcher
	mu        sync.Mutex
	maxBodies int
}

func (f *batchRecordingFetcher) FetchHeaders(_ context.Context, start, end uint64, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	headers := make([]*types.Header, 0, end-start)
	for _, block := range f.blocks[start:min(end, uint64(len(f.blocks)))] {
		headers = append(headers, block.HeaderNoCopy())
	}
	return p2p.FetcherResponse[[]*types.Header]{Data: headers}, nil
}

func (f *batchRecordingFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *p2p.PeerId, opts ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error) {
	f.mu.Lock()
	f.maxBodies = max(f.maxBodies, len(headers))
	f.mu.Unlock()
	return f.downloadChainFetcher.FetchBodies(ctx, headers, peerId, opts...)
}

func TestDownloadUsesConfiguredBlocksBatchSize(t *testing.T) {
	config := &chain.Config{}
	blocks := downloadTestChain(nil, nil, nil, nil, nil, nil)
	logger := testlog.Logger(t, log.LvlCrit)
	tracker := p2p.NewPeerTracker(logger, nil)
	tracker.PeerConnected(p2p.PeerIdFromUint64(1))
	fetcher := &batchRecordingFetcher{downloadChainFetcher: downloadChainFetcher{blocks: blocks}}
	bbd := p2p.NewBackwardBlockDownloader(logger, fetcher, tracker, t.TempDir())
	genesis := blocks[0].HeaderNoCopy()
	syncCfg := ethconfig.Sync{LoopBlockLimit: 500, MaxReorgDepth: 96, BlockDownload: p2pcfg.DefaultBlockDownload}
	syncCfg.BlockDownload.BlocksBatchSize = 2
	e := NewEngineBlockDownloader(
		t.Context(), logger, &sizeCheckingExecutionModule{config: config, genesis: genesis, insertErr: context.Canceled},
		downloadBlockReader{genesis: genesis}, mdbxtest.NewTestDB(t, dbcfg.ChainDB), config, syncCfg, bbd,
	)
	err := e.processReq(t.Context(), BackwardDownloadRequest{MissingHash: blocks[len(blocks)-1].Hash(), Trigger: FcuTrigger})
	require.ErrorIs(t, err, context.Canceled)
	fetcher.mu.Lock()
	maxBodies := fetcher.maxBodies
	fetcher.mu.Unlock()
	require.Positive(t, maxBodies)
	require.LessOrEqual(t, maxBodies, 2)
}

type missingSegmentExecutionModule struct{ sizeCheckingExecutionModule }

func (*missingSegmentExecutionModule) ValidateChain(context.Context, *types.Block) (execmodule.ValidationResult, error) {
	return execmodule.ValidationResult{ValidationStatus: execmodule.ExecutionStatusMissingSegment}, nil
}

type messageCaptureHandler struct{ messages []string }

func (h *messageCaptureHandler) Log(r *log.Record) error {
	h.messages = append(h.messages, r.Msg)
	return nil
}
func (h *messageCaptureHandler) Enabled(context.Context, log.Lvl) bool { return true }

func TestDownloadedChainTipNotValidatedIsNotReportedValid(t *testing.T) {
	config := &chain.Config{}
	blocks := downloadTestChain(nil, nil)
	parent, tip := blocks[1], blocks[2]
	e := newSizeCheckingDownloader(t, config, blocks, nil)
	exec := &missingSegmentExecutionModule{sizeCheckingExecutionModule{config: config, genesis: blocks[0].HeaderNoCopy()}}
	e.chainRW = chainreader.NewChainReaderEth1(config, exec, 0)
	handler := &messageCaptureHandler{}
	e.logger = log.New()
	e.logger.SetHandler(handler)
	err := e.processReq(t.Context(), BackwardDownloadRequest{
		MissingHash: parent.Hash(), Trigger: NewPayloadTrigger, ValidateChainTip: tip,
	})
	require.NoError(t, err)
	require.Contains(t, handler.messages, "[EngineBlockDownloader] block verification skipped")
	require.NotContains(t, handler.messages, "[EngineBlockDownloader] blocks verification successful")
}
