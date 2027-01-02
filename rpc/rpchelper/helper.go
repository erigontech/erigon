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

package rpchelper

import (
	"context"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// NonCanonicalHashError reports a known block hash that is not on the canonical chain.
type NonCanonicalHashError struct{ hash common.Hash }

func (e NonCanonicalHashError) ErrorCode() int { return -32603 }

func (e NonCanonicalHashError) Error() string {
	return fmt.Sprintf("hash %x is not currently canonical", e.hash)
}

// CanonicalBlockNumberByHash returns the height of a known hash and whether hash is
// the canonical block at that height.
func CanonicalBlockNumberByHash(ctx context.Context, hash common.Hash, tx kv.Tx, br dbservices.FullBlockReader) (number uint64, known, canonical bool, err error) {
	n, err := br.HeaderNumber(ctx, tx, hash)
	if err != nil || n == nil {
		return 0, false, false, err
	}
	ch, ok, err := br.CanonicalHash(ctx, tx, *n)
	if err != nil {
		return 0, false, false, err
	}
	return *n, true, ok && ch == hash, nil
}

// BlockNotExecutedError reports a block past the execution stage's progress.
type BlockNotExecutedError struct{ Block, LastExecuted uint64 }

func (e *BlockNotExecutedError) Error() string {
	return fmt.Sprintf("block %d is not executed (last executed: %d)", e.Block, e.LastExecuted)
}

func CheckBlockExecuted(tx kv.Tx, blockNumber uint64) error {
	lastExecutedBlock, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return err
	}

	if blockNumber > lastExecutedBlock {
		return &BlockNotExecutedError{Block: blockNumber, LastExecuted: lastExecutedBlock}
	}

	return nil
}

// GetBlockNumber resolves a block selector within the view tx already carries:
// a plain tx reads the committed view, an overlay-aware tx (see
// Filters.BeginTemporalRoWithOverlay) reads that overlay generation. The
// resolver never changes the view, so dependent reads can reuse tx.
//
// It has no pending-block source: "pending" resolves to the latest executed
// block. Endpoints that serve the in-memory pending block pre-check it
// themselves before calling here.
func GetBlockNumber(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, tx kv.Tx, br dbservices.FullBlockReader) (uint64, common.Hash, bool, error) {
	bn, bh, latest, found, err := _GetBlockNumber(ctx, blockNrOrHash.RequireCanonical, blockNrOrHash, tx, br)
	if err != nil {
		return 0, common.Hash{}, false, err
	}
	if !found {
		return bn, bh, latest, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
	}
	return bn, bh, latest, err
}

func GetCanonicalBlockNumber(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, tx kv.Tx, br dbservices.FullBlockReader) (uint64, common.Hash, bool, error) {
	bn, bh, latest, found, err := _GetBlockNumber(ctx, true, blockNrOrHash, tx, br)
	if err != nil {
		return 0, common.Hash{}, false, err
	}
	if !found {
		return bn, bh, latest, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
	}
	return bn, bh, latest, nil
}

// ResolveExecutedBlock resolves the block like GetCanonicalBlockNumber (or
// GetBlockNumber without requireCanonical) and then checks it like
// CheckBlockExecuted, both against a single read of the execution progress in tx.
func ResolveExecutedBlock(ctx context.Context, requireCanonical bool, blockNrOrHash rpc.BlockNumberOrHash, tx kv.Tx, br dbservices.FullBlockReader) (uint64, common.Hash, bool, error) {
	executed, err := GetLatestExecutedBlockNumber(tx)
	if err != nil {
		return 0, common.Hash{}, false, err
	}
	bn, bh, latest, found, err := resolveBlockNumber(ctx, requireCanonical, blockNrOrHash, tx, br, executed)
	if err != nil {
		return 0, common.Hash{}, false, err
	}
	if !found {
		return 0, common.Hash{}, false, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
	}
	if bn > executed {
		return 0, common.Hash{}, false, &BlockNotExecutedError{Block: bn, LastExecuted: executed}
	}
	return bn, bh, latest, nil
}

func _GetBlockNumber(ctx context.Context, requireCanonical bool, blockNrOrHash rpc.BlockNumberOrHash, tx kv.Tx, br dbservices.FullBlockReader) (blockNumber uint64, hash common.Hash, latest bool, found bool, err error) {
	plainStateBlockNumber, err := GetLatestExecutedBlockNumber(tx)
	if err != nil {
		return 0, common.Hash{}, false, false, err
	}
	return resolveBlockNumber(ctx, requireCanonical, blockNrOrHash, tx, br, plainStateBlockNumber)
}

// EarliestBlockReader is a block reader that knows the lowest block the node
// serves, which the "earliest" tag names.
type EarliestBlockReader interface {
	EarliestBlock(ctx context.Context, tx kv.Tx) (uint64, error)
}

// ResolveEarliestBlock returns the block the "earliest" tag names. A reader without
// EarliestBlock is an error: the physical floor would hide the retention boundary.
func ResolveEarliestBlock(ctx context.Context, tx kv.Tx, br dbservices.FullBlockReader) (uint64, error) {
	r, ok := br.(EarliestBlockReader)
	if !ok {
		return 0, fmt.Errorf("block reader %T cannot resolve the earliest block", br)
	}
	return r.EarliestBlock(ctx, tx)
}

func resolveBlockNumber(ctx context.Context, requireCanonical bool, blockNrOrHash rpc.BlockNumberOrHash, tx kv.Tx, br dbservices.FullBlockReader, plainStateBlockNumber uint64) (blockNumber uint64, hash common.Hash, latest bool, found bool, err error) {
	var ok bool
	hash, ok = blockNrOrHash.Hash()
	if !ok {
		number := *blockNrOrHash.BlockNumber
		switch number {
		case rpc.LatestBlockNumber:
			blockNumber, hash, err = forkchoiceBlock(tx, rawdb.ReadForkchoiceHead(tx))
			if err != nil {
				return 0, common.Hash{}, false, false, err
			}
			if hash == (common.Hash{}) {
				blockNumber = plainStateBlockNumber
			}
		case rpc.EarliestBlockNumber:
			blockNumber, err = ResolveEarliestBlock(ctx, tx, br)
			if err != nil {
				return 0, common.Hash{}, false, false, err
			}
		case rpc.FinalizedBlockNumber:
			blockNumber, hash, err = taggedForkchoiceBlock(tx, "finalized", rawdb.ReadForkchoiceFinalized(tx))
			if err != nil {
				return 0, common.Hash{}, false, false, err
			}
		case rpc.SafeBlockNumber:
			blockNumber, hash, err = taggedForkchoiceBlock(tx, "safe", rawdb.ReadForkchoiceSafe(tx))
			if err != nil {
				return 0, common.Hash{}, false, false, err
			}
		case rpc.PendingBlockNumber, rpc.LatestExecutedBlockNumber:
			blockNumber = plainStateBlockNumber
		default:
			blockNumber = uint64(number.Int64())
		}
		if hash == (common.Hash{}) {
			hash, ok, err = br.CanonicalHash(ctx, tx, blockNumber)
			if err != nil {
				return 0, common.Hash{}, false, false, err
			}
			if !ok {
				return blockNumber, hash, blockNumber == plainStateBlockNumber, false, nil
			}
		}
	} else {
		var known, canonical bool
		blockNumber, known, canonical, err = CanonicalBlockNumberByHash(ctx, hash, tx, br)
		if err != nil {
			return 0, common.Hash{}, false, false, err
		}
		if !known {
			return 0, common.Hash{}, false, false, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
		}
		if requireCanonical && !canonical {
			return 0, common.Hash{}, false, false, NonCanonicalHashError{hash}
		}
	}
	return blockNumber, hash, blockNumber == plainStateBlockNumber, true, nil
}

func CreateStateReader(ctx context.Context, tx kv.TemporalTx, br dbservices.FullBlockReader, blockNrOrHash rpc.BlockNumberOrHash, txnIndex int, stateCache kvcache.Cache, txNumReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	blockNumber, _, latest, found, err := _GetBlockNumber(ctx, true, blockNrOrHash, tx, br)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rpc.BlockNotFoundErr{BlockId: blockNrOrHash.String()}
	}
	return CreateStateReaderFromBlockNumber(ctx, tx, blockNumber, latest, txnIndex, stateCache, txNumReader)
}

func CreateStateReaderFromBlockNumber(ctx context.Context, tx kv.TemporalTx, blockNumber uint64, latest bool, txnIndex int, stateCache kvcache.Cache, txNumsReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	cacheView, err := stateCache.View(ctx, tx)
	if err != nil {
		return nil, err
	}
	if latest {
		return CreateLatestCachedStateReader(cacheView, tx), nil
	}
	return CreateHistoryCachedStateReader(ctx, cacheView, tx, blockNumber+1, txnIndex, txNumsReader)
}

func CreateUncachedStateReaderFromBlockNumber(ctx context.Context, tx kv.TemporalTx, blockNumber uint64, latest bool, txnIndex int, txNumsReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	if latest {
		return NewLatestStateReader(execctx.NewTemporalTxStateGetter(tx)), nil
	}
	return CreateHistoryStateReader(ctx, tx, blockNumber+1, txnIndex, txNumsReader)
}

func CreateHistoryStateReader(ctx context.Context, tx kv.TemporalTx, blockNumber uint64, txnIndex int, txNumsReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	minTxNum, err := txNumsReader.Min(ctx, tx, blockNumber)
	if err != nil {
		return nil, err
	}
	txNum := uint64(int(minTxNum) + txnIndex + /* 1 system txNum in beginning of block */ 1)
	return CreateHistoryStateReaderAtTxNum(ctx, tx, blockNumber, txNum, txNumsReader)
}

// CreateHistoryStateReaderAtTxNum checks history availability at an already resolved txNum.
// blockNumber is used only in pruning errors.
func CreateHistoryStateReaderAtTxNum(ctx context.Context, tx kv.TemporalTx, blockNumber, txNum uint64, txNumsReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	minHistoryTxNum, err := state.StateHistoryStartTxNum(tx)
	if err != nil {
		return nil, err
	}
	if txNum < minHistoryTxNum {
		firstAvailBlock, _, _ := txNumsReader.FindBlockNum(ctx, tx, minHistoryTxNum)
		return nil, fmt.Errorf("%w: requested block %d, history is available from block %d", state.ErrPruned, blockNumber, firstAvailBlock)
	}
	return state.NewHistoryReaderV3(tx, txNum), nil
}

func NewLatestStateReader(getter execctxapi.StateGetter) state.StateReader {
	return state.NewReaderV3(getter)
}

func NewLatestStateWriter(tx kv.TemporalTx, domains *execctx.SharedDomains, blockReader dbservices.FullBlockReader, blockNum uint64) state.StateWriter {
	minTxNum, err := blockReader.TxnumReader().Min(context.Background(), tx, blockNum)
	if err != nil {
		panic(err)
	}
	txNum := uint64(int(minTxNum) + /* 1 system txNum in beginning of block */ 1)
	return state.NewWriter(domains.AsPutDel(tx), nil, txNum)
}

func CreateLatestCachedStateReader(cache kvcache.CacheView, tx kv.TemporalTx) state.StateReader {
	return state.NewCachedReader3(cache, tx)
}

type asOfView interface {
	GetAsOf(key []byte, ts uint64) (v []byte, ok bool, err error)
}

func CreateHistoryCachedStateReader(ctx context.Context, cache kvcache.CacheView, tx kv.TemporalTx, blockNumber uint64, txnIndex int, txNumsReader rawdbv3.TxNumsReader) (state.StateReader, error) {
	asOfView, ok := cache.(asOfView)
	if !ok {
		return nil, fmt.Errorf("%T does not implement GetAsOf at: %s", cache, dbg.Stack())
	}
	minTxNum, err := txNumsReader.Min(ctx, tx, blockNumber)
	if err != nil {
		return nil, err
	}
	txNum := uint64(int(minTxNum) + txnIndex + /* 1 system txNum in beginning of block */ 1)
	minHistoryTxNum, err := state.StateHistoryStartTxNum(tx)
	if err != nil {
		return nil, err
	}
	if txNum < minHistoryTxNum {
		return nil, fmt.Errorf("%w: block tx: %d, min tx: %d", state.ErrPruned, txNum, minHistoryTxNum)
	}
	return &cachedHistoryReaderV3{
		cache:     asOfView,
		reader:    state.NewHistoryReaderV3(tx, txNum),
		composite: make([]byte, 0, len(common.Address{})+len(common.Hash{})),
	}, nil
}

type cachedHistoryReaderV3 struct {
	cache     asOfView
	reader    *state.HistoryReaderV3
	composite []byte
	addr      common.Address
}

func (hr *cachedHistoryReaderV3) SetTrace(trace bool, tracePrefix string) {
	hr.reader.SetTrace(trace, tracePrefix)
}

func (hr *cachedHistoryReaderV3) Trace() bool {
	return hr.reader.Trace()
}

func (hr *cachedHistoryReaderV3) TracePrefix() string {
	return hr.reader.TracePrefix()
}

func (hr *cachedHistoryReaderV3) GetTxNum() uint64 {
	return hr.reader.GetTxNum()
}

func (hr *cachedHistoryReaderV3) SetTxNum(txNum uint64) {
	hr.reader.SetTxNum(txNum)
}

func (hr *cachedHistoryReaderV3) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	return hr.ReadAccountByPlainAddr(address.Value())
}

func (hr *cachedHistoryReaderV3) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	hr.addr = address
	enc, ok, err := hr.cache.GetAsOf(hr.addr[:], hr.reader.GetTxNum())
	if err != nil {
		return nil, err
	}

	if ok {
		if len(enc) == 0 {
			return nil, nil
		}
		var a accounts.Account
		if err := accounts.DeserialiseV3(&a, enc); err != nil {
			return nil, fmt.Errorf("%sread account data (cache)(%x): %w", hr.TracePrefix(), address, err)
		}
		return &a, nil
	}

	return hr.reader.ReadAccountByPlainAddr(address)
}

// HasAccount answers from the cached encoding's length, so a historical existence check
// costs no DeserialiseV3 either.
func (hr *cachedHistoryReaderV3) HasAccount(address common.Address) (bool, error) {
	hr.addr = address
	enc, ok, err := hr.cache.GetAsOf(hr.addr[:], hr.reader.GetTxNum())
	if err != nil {
		return false, err
	}
	if ok {
		return len(enc) > 0, nil
	}
	return hr.reader.HasAccount(address)
}

// ReadAccountDataForDebug - is like ReadAccountData, but without adding key to `readList`.
// Used to get `prev` account balance
func (hr *cachedHistoryReaderV3) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return hr.ReadAccountData(address)
}

func (hr *cachedHistoryReaderV3) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	addressValue := address.Value()
	keyValue := key.Value()
	hr.composite = append(append(hr.composite[:0], addressValue[:]...), keyValue[:]...)
	enc, ok, err := hr.cache.GetAsOf(hr.composite, hr.reader.GetTxNum())
	if err != nil {
		return uint256.Int{}, false, err
	}
	if ok {
		var res uint256.Int
		(&res).SetBytes(enc)
		return res, ok, err
	}
	return hr.reader.ReadAccountStorage(address, key)
}

func (hr *cachedHistoryReaderV3) ReadAccountCode(address accounts.Address) ([]byte, error) {
	return hr.reader.ReadAccountCode(address)
}

func (hr *cachedHistoryReaderV3) ReadAccountCodeSize(address accounts.Address) (int, error) {
	return hr.reader.ReadAccountCodeSize(address)
}

func (hr *cachedHistoryReaderV3) ReadAccountIncarnation(address accounts.Address) (uint64, error) {
	return 0, nil
}
