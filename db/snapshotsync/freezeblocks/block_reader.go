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

package freezeblocks

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

type RemoteBlockReader struct {
	client       remoteproto.ETHBACKENDClient
	txNumsReader rawdbv3.TxNumsReader

	frozenBlocks        concurrent.CachedValue[uint64]
	frozenBlocksTimeout time.Duration
}

func (r *RemoteBlockReader) CanPruneTo(uint64) uint64 {
	panic("not implemented")
}

func (r *RemoteBlockReader) CurrentBlock(tx kv.Tx) (*types.Block, error) {
	headHash := rawdb.ReadHeadBlockHash(tx)
	headNumber, err := r.HeaderNumber(context.Background(), tx, headHash)
	if err != nil {
		return nil, fmt.Errorf("failed ReadCanonicalHash: %w", err)
	}
	if headNumber == nil {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(context.Background(), tx, headHash, *headNumber)
	return block, err
}

func (r *RemoteBlockReader) MinimumBlockAvailable(ctx context.Context, tx kv.Tx) (uint64, error) {
	reply, err := r.client.MinimumBlockAvailable(ctx, &emptypb.Empty{})
	if err != nil {
		return 0, err
	}

	// Older servers report 1 for an unpruned MDBX range even though genesis
	// is retained.
	if reply.BlockNum == 1 {
		return 0, nil
	}
	return reply.BlockNum, nil
}

func (r *RemoteBlockReader) RawTransactions(ctx context.Context, tx kv.Getter, fromBlock, toBlock uint64) (txs [][]byte, err error) {
	panic("not implemented")
}

func (r *RemoteBlockReader) FirstTxnNumNotInSnapshots(_ kv.Getter) uint64 {
	panic("not implemented")
}

func (r *RemoteBlockReader) ReadAncestor(tx kv.Getter, hash common.Hash, number, ancestor uint64, maxNonCanonical *uint64) (common.Hash, uint64) {
	panic("not implemented")
}

func (r *RemoteBlockReader) HeadersRangeInView(tx kv.Getter, walker func(header *types.Header) error) error {
	panic("not implemented")
}

func (r *RemoteBlockReader) Integrity(_ context.Context, _ kv.Getter) error {
	panic("not implemented")
}

func (r *RemoteBlockReader) BadHeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (blockHeight *uint64, err error) {
	return rawdb.ReadBadHeaderNumber(tx, hash)
}

func (r *RemoteBlockReader) BlockByNumber(ctx context.Context, tx kv.Tx, number uint64) (*types.Block, error) {
	hash, ok, err := r.CanonicalHash(ctx, tx, number)
	if err != nil {
		return nil, fmt.Errorf("failed ReadCanonicalHash: %w", err)
	}
	if !ok {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(ctx, tx, hash, number)
	return block, err
}

func (r *RemoteBlockReader) BlockByHash(ctx context.Context, tx kv.Tx, hash common.Hash) (*types.Block, error) {
	number, err := r.HeaderNumber(ctx, tx, hash)
	if err != nil {
		return nil, err
	}
	if number == nil {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(ctx, tx, hash, *number)
	return block, err
}

func (r *RemoteBlockReader) HeaderByNumber(ctx context.Context, tx kv.Getter, blockHeight uint64) (*types.Header, error) {
	canonicalHash, ok, err := r.CanonicalHash(ctx, tx, blockHeight)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(ctx, tx, canonicalHash, blockHeight)
	if err != nil {
		return nil, err
	}
	return block.Header(), nil
}
func (r *RemoteBlockReader) Snapshots() dbservices.BlockSnapshots   { panic("not implemented") }
func (r *RemoteBlockReader) AllTypes() []snaptype.Type              { panic("not implemented") }
func (r *RemoteBlockReader) FrozenBlocksInView(tx kv.Getter) uint64 { panic("not supported") }
func (r *RemoteBlockReader) FreezingCfg() ethconfig.BlocksFreezing  { panic("not supported") }

// FrozenBlocks answers with the count alone. The zero it hands out before the backend
// ever answers reads as "no snapshots", which is what FrozenBlocksObserved separates.
func (r *RemoteBlockReader) FrozenBlocks() uint64 {
	value, _ := r.FrozenBlocksObserved()
	return value
}

// FrozenBlocksObserved reports the count and whether it was successfully observed.
// Stale observations are served while a refresh runs in the background; before
// the first observation, it waits at most one fetch timeout. Failed attempts
// back off for the cache TTL.
func (r *RemoteBlockReader) FrozenBlocksObserved() (uint64, bool) {
	value, observed, fresh := r.frozenBlocks.Load()
	if fresh {
		return value, observed
	}
	refreshed := r.frozenBlocks.Go(func() (uint64, bool, error) {
		return r.fetchFrozenBlocks(context.Background())
	})
	if observed {
		return value, true
	}
	select {
	case <-refreshed:
	case <-time.After(r.frozenBlocksTimeout):
	}
	value, observed, _ = r.frozenBlocks.Load()
	return value, observed
}

// The frozen range only grows, so a cached positive answer remains valid.
func (r *RemoteBlockReader) IsFrozen(ctx context.Context, blockNum uint64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	frozen, observed, _ := r.frozenBlocks.Load()
	if observed && frozen > 0 && blockNum <= frozen {
		return true, nil
	}
	// One caller's cancellation must not fail a shared refresh or start its
	// failure backoff. The fetch retains its own timeout.
	refresh := func() (uint64, bool, error) {
		return r.fetchFrozenBlocks(context.WithoutCancel(ctx))
	}
	frozen, startedFetch, err := r.frozenBlocks.ProduceAsync(ctx, refresh)
	if !startedFetch && err == nil && ctx.Err() == nil && (frozen == 0 || blockNum > frozen) {
		// A shared fetch may have started before this request's database view.
		// Its lower count cannot rule the block out. The next fetch starts after
		// this request, so its result is fresh even if another caller starts it.
		frozen, _, err = r.frozenBlocks.ProduceAsync(ctx, refresh)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	return frozen > 0 && blockNum <= frozen, err
}

func (r *RemoteBlockReader) fetchFrozenBlocks(ctx context.Context) (uint64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.frozenBlocksTimeout)
	defer cancel()
	reply, err := r.client.FrozenBlocks(ctx, &emptypb.Empty{})
	if err != nil {
		log.Warn("[frozen-blocks] backend did not answer", "err", err)
		return 0, false, err
	}
	return reply.FrozenBlocks, true, nil
}

func (r *RemoteBlockReader) HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (*types.Header, error) {
	blockNum, err := r.HeaderNumber(ctx, tx, hash)
	if err != nil {
		return nil, err
	}
	if blockNum == nil {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(ctx, tx, hash, *blockNum)
	if err != nil {
		return nil, err
	}
	return block.Header(), nil
}

func (r *RemoteBlockReader) CanonicalHash(ctx context.Context, tx kv.Getter, blockHeight uint64) (h common.Hash, ok bool, err error) {
	reply, err := r.client.CanonicalHash(ctx, &remoteproto.CanonicalHashRequest{BlockNumber: blockHeight})
	if err != nil {
		return common.Hash{}, false, err
	}
	if reply == nil || reply.Hash == nil {
		return h, false, nil
	}
	h = gointerfaces.ConvertH256ToHash(reply.Hash)
	return h, h != emptyHash, nil
}

func (r *RemoteBlockReader) BlockForTxNum(ctx context.Context, tx kv.Tx, txnNum uint64) (blockNum uint64, ok bool, err error) {
	reply, err := r.client.BlockForTxNum(ctx, &remoteproto.BlockForTxNumRequest{Txnum: txnNum})
	if err != nil {
		return 0, false, err
	}
	if reply == nil {
		return 0, false, nil
	}
	return reply.BlockNumber, reply.Present, nil
}

var _ dbservices.FullBlockReader = &RemoteBlockReader{}

func NewRemoteBlockReader(client remoteproto.ETHBACKENDClient) *RemoteBlockReader {
	br := &RemoteBlockReader{
		client:              client,
		frozenBlocksTimeout: 5 * time.Second,
	}
	br.frozenBlocks.SetTTL(30 * time.Second)
	br.txNumsReader = rawdbv3.TxNums.WithCustomReadTxNumFunc(TxBlockIndexFromBlockReader(br))
	return br
}

func (r *RemoteBlockReader) TxnLookup(ctx context.Context, tx kv.Tx, txnHash common.Hash) (uint64, uint64, bool, error) {
	reply, err := r.client.TxnLookup(ctx, &remoteproto.TxnLookupRequest{TxnHash: gointerfaces.ConvertHashToH256(txnHash)})
	if err != nil {
		return 0, 0, false, err
	}
	if reply == nil {
		return 0, 0, false, nil
	}

	// Not a perfect solution, assumes there are no transactions in block 0 (same check on server side)
	if reply.BlockNumber == 0 && reply.TxNumber == 0 {
		return reply.BlockNumber, reply.TxNumber, false, nil
	}

	return reply.BlockNumber, reply.TxNumber, true, nil
}

func (r *RemoteBlockReader) TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, i int) (types.Transaction, bool, error) {
	canonicalHash, ok, err := r.CanonicalHash(ctx, tx, blockNum)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	b, err := r.BodyWithTransactions(ctx, tx, canonicalHash, blockNum)
	if err != nil {
		return nil, false, err
	}
	if b == nil {
		return nil, false, nil
	}
	if i < 0 || i >= len(b.Transactions) {
		return nil, false, nil
	}
	return b.Transactions[i], true, nil
}

func (r *RemoteBlockReader) TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, _ uint64, i int) (common.Hash, bool, error) {
	txn, ok, err := r.TxnByIdxInBlock(ctx, tx, blockNum, i)
	if err != nil || !ok {
		return common.Hash{}, false, err
	}
	return txn.Hash(), true, nil
}

func (r *RemoteBlockReader) HasSenders(ctx context.Context, _ kv.Getter, hash common.Hash, blockHeight uint64) (bool, error) {
	panic("HasSenders is low-level method, don't use it in RPCDaemon")
}

// BlockWithSendersAndTxnHashes is BlockWithSenders: the block comes from the backend as RLP, so
// its txns are hashed on demand.
func (r *RemoteBlockReader) BlockWithSendersAndTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Block, []common.Address, error) {
	return r.BlockWithSenders(ctx, tx, hash, blockHeight)
}

func (r *RemoteBlockReader) block(ctx context.Context, req *remoteproto.BlockRequest) (*remoteproto.BlockReply, *types.Block, error) {
	reply, err := r.client.Block(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	if len(reply.BlockRlp) == 0 {
		// block not found
		return nil, nil, nil
	}
	block := &types.Block{}
	if err := rlp.DecodeBytes(reply.BlockRlp, block); err != nil {
		return nil, nil, err
	}
	return reply, block, nil
}

func (r *RemoteBlockReader) BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Block, []common.Hash, uint64, error) {
	reply, block, err := r.block(ctx, &remoteproto.BlockRequest{BlockHash: gointerfaces.ConvertHashToH256(hash), BlockHeight: blockHeight, TxnHashesOnly: true})
	if err != nil || block == nil {
		return nil, nil, 0, err
	}
	if reply.Size == 0 {
		block, txnHashes, size := types.SplitTxnHashes(block)
		return block, txnHashes, size, nil
	}
	if len(reply.TxnHashes)%length.Hash != 0 {
		return nil, nil, 0, fmt.Errorf("block %d %x: %d bytes of transaction hashes", blockHeight, hash, len(reply.TxnHashes))
	}
	txnHashes := make([]common.Hash, len(reply.TxnHashes)/length.Hash)
	for i := range txnHashes {
		txnHashes[i].SetBytes(reply.TxnHashes[i*length.Hash : (i+1)*length.Hash])
	}
	return block, txnHashes, reply.Size, nil
}

func (r *RemoteBlockReader) BlockWithSenders(ctx context.Context, _ kv.Getter, hash common.Hash, blockHeight uint64) (block *types.Block, senders []common.Address, err error) {
	reply, block, err := r.block(ctx, &remoteproto.BlockRequest{BlockHash: gointerfaces.ConvertHashToH256(hash), BlockHeight: blockHeight})
	if err != nil || block == nil {
		return nil, nil, err
	}
	senders = make([]common.Address, len(reply.Senders)/20)
	for i := range senders {
		senders[i].SetBytes(reply.Senders[i*20 : (i+1)*20])
	}
	if len(senders) == block.Transactions().Len() { // it's fine if no senders provided - they can be lazy recovered
		block.SendersToTxs(senders)
	}
	return block, senders, nil
}

func (r *RemoteBlockReader) IterateFrozenBodies(_ kv.Getter, _ func(blockNum uint64, baseTxNum uint64, txCount uint64) error) error {
	panic("not implemented")
}

func (r *RemoteBlockReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Header, error) {
	block, _, err := r.BlockWithSenders(ctx, tx, hash, blockHeight)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return block.Header(), nil
}

func (r *RemoteBlockReader) Body(ctx context.Context, _ kv.Getter, hash common.Hash, blockHeight uint64) (*types.Body, uint32, error) {
	reply, err := r.client.BlockBody(ctx, &remoteproto.BlockRequest{BlockHash: gointerfaces.ConvertHashToH256(hash), BlockHeight: blockHeight})
	if err != nil {
		return nil, 0, err
	}
	if len(reply.BodyRlp) == 0 {
		return nil, 0, nil
	}
	body := new(types.Body)
	if err := rlp.DecodeBytes(reply.BodyRlp, body); err != nil {
		return nil, 0, err
	}
	return body, reply.TxCount, nil
}

func (r *RemoteBlockReader) IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (bool, error) {
	expected, ok, err := r.CanonicalHash(ctx, tx, blockHeight)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	return expected == hash, nil
}

func (r *RemoteBlockReader) BodyWithRawTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.RawBody, error) {
	body, err := r.BodyWithTransactions(ctx, tx, hash, blockHeight)
	if err != nil || body == nil {
		return nil, err
	}
	return body.BinaryRawBody()
}

func (r *RemoteBlockReader) BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (body *types.Body, err error) {
	block, _, err := r.BlockWithSenders(ctx, tx, hash, blockHeight)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return block.Body(), nil
}

func (r *RemoteBlockReader) HeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	resp, err := r.client.HeaderNumber(ctx, &remoteproto.HeaderNumberRequest{Hash: gointerfaces.ConvertHashToH256(hash)})
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, nil
	}
	return resp.Number, nil
}

func (r *RemoteBlockReader) BodyRlp(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (bodyRlp rlp.RawValue, err error) {
	body, err := r.BodyWithTransactions(ctx, tx, hash, blockHeight)
	if err != nil {
		return nil, err
	}
	if body == nil {
		// A nil body still encodes as an empty list, which a caller cannot tell
		// apart from a block that genuinely holds no transactions.
		return nil, nil
	}
	bodyRlp, err = rlp.EncodeToBytes(body)
	if err != nil {
		return nil, err
	}
	return bodyRlp, nil
}

func (r *RemoteBlockReader) Ready(ctx context.Context) <-chan error {
	// TODO this should probably check with the remote connection, at
	// the moment it just returns the ctx err to be non blocking
	ch := make(chan error, 1)
	ch <- ctx.Err()
	return ch
}

func (r *RemoteBlockReader) CanonicalBodyForStorage(ctx context.Context, tx kv.Getter, blockNum uint64) (body *types.BodyForStorage, err error) {
	bdRaw, err := r.client.CanonicalBodyForStorage(ctx, &remoteproto.CanonicalBodyForStorageRequest{BlockNumber: blockNum})
	if err != nil {
		return nil, err
	}
	if len(bdRaw.Body) == 0 {
		return nil, nil
	}
	body = &types.BodyForStorage{}
	err = rlp.DecodeBytes(bdRaw.Body, body)
	if err != nil {
		return nil, err
	}
	return body, nil
}

func (r *RemoteBlockReader) TxnumReader() rawdbv3.TxNumsReader {
	if r == nil {
		// tests
		return rawdbv3.TxNums.WithCustomReadTxNumFunc(TxBlockIndexFromBlockReader(nil))
	}
	return r.txNumsReader
}

// BlockReader can read blocks from db and snapshots
type BlockReader struct {
	sn           *blocksnapshots.RoSnapshots
	txNumsReader rawdbv3.TxNumsReader
	txNumCache   *BlockTxNumLookupCache

	// files are immutable: no reorgs, on updates - means no invalidation needed
	headerByNumCache   *lru.Cache[uint64, *types.Header]
	canonicalHashCache *lru.Cache[uint64, common.Hash]
}

var (
	headerByNumCacheSize   = dbg.EnvInt("RPC_HEADER_BY_NUM_LRU", 1_000)
	canonicalHashCacheSize = dbg.EnvInt("RPC_CANONICAL_HASH_LRU", 10_000)
)

func NewBlockReader(snapshots dbservices.BlockSnapshots) *BlockReader {
	sn, _ := snapshots.(*blocksnapshots.RoSnapshots)
	br := &BlockReader{sn: sn, txNumCache: NewBlockTxNumLookupCache(20)}
	br.headerByNumCache, _ = lru.New[uint64, *types.Header](headerByNumCacheSize)
	br.canonicalHashCache, _ = lru.New[uint64, common.Hash](canonicalHashCacheSize)
	br.txNumsReader = rawdbv3.TxNums.WithCustomReadTxNumFunc(TxBlockIndexFromBlockReader(br))
	return br
}

func (r *BlockReader) CanPruneTo(currentBlockInDB uint64) uint64 {
	return CanDeleteTo(currentBlockInDB, r.sn.BlocksAvailable())
}
func (r *BlockReader) Snapshots() dbservices.BlockSnapshots   { return r.sn }
func (r *BlockReader) Ready(ctx context.Context) <-chan error { return r.sn.Ready(ctx) }

func (r *BlockReader) AllTypes() []snaptype.Type {
	return slices.Clone(r.sn.Types())
}

func (r *BlockReader) FrozenBlocks() uint64 { return r.sn.BlocksAvailable() }

func (r *BlockReader) FrozenBlocksObserved() (uint64, bool) { return r.sn.BlocksAvailable(), true }

func (r *BlockReader) IsFrozen(_ context.Context, blockNum uint64) (bool, error) {
	frozen := r.sn.BlocksAvailable()
	return frozen > 0 && blockNum <= frozen, nil
}

// FrozenBlocksInView is FrozenBlocks as seen by tx: a caller that then reads the block
// must ask the same generation it reads from, not the live set that may be ahead of it.
func (r *BlockReader) FrozenBlocksInView(tx kv.Getter) uint64 { return r.view(tx).BlocksAvailable() }

// HeadersRangeInView walks the headers of tx's pinned generation, so a pass that
// reads its other blocks through tx walks the same set it bounds itself by.
func (r *BlockReader) HeadersRangeInView(tx kv.Getter, walker func(header *types.Header) error) error {
	return ForEachHeaderInView(r.view(tx), walker)
}

// MinimumBlockAvailable returns a best-effort block-availability floor from tx's
// pinned snapshots, falling back to MDBX when the snapshot set is incomplete.
// If MDBX has no body after genesis, it keeps the bound from the available snapshot
// types; this does not guarantee that a complete block exists at that height.
// tx must carry a pinned block-files view, even for MDBX-only reads.
// A nil tx or a tx without that view causes a panic.
func (r *BlockReader) MinimumBlockAvailable(ctx context.Context, tx kv.Tx) (uint64, error) {
	view := r.view(tx)
	var snapshotMin uint64
	if view.BlocksAvailable() > 0 {
		complete := true
		for _, snapType := range snaptype2.BlockSnapshotTypes {
			segments := view.Segments(snapType)
			if len(segments) == 0 {
				complete = false
				continue
			}
			snapshotMin = max(snapshotMin, segments[0].From())
		}
		if complete {
			return snapshotMin, nil
		}
	}

	dbMinBlock, found, err := r.findFirstCompleteBlock(tx)
	if err != nil {
		return 0, fmt.Errorf("failed to find first complete block in database: %w", err)
	}
	if !found {
		return snapshotMin, nil
	}

	return dbMinBlock, nil
}

// findFirstCompleteBlock reports the retained MDBX range, including genesis when
// block 1 is present. Genesis alone gives no answer about the contiguous range.
func (r *BlockReader) findFirstCompleteBlock(tx kv.Tx) (uint64, bool, error) {
	secondKey, err := rawdbv3.SecondKey(tx, kv.BlockBody)
	if err != nil {
		return 0, false, fmt.Errorf("failed to get first BlockBody key after genesis: %w", err)
	}

	if len(secondKey) < 8 { // incomplete key, no block found
		return 0, false, nil
	}

	result := binary.BigEndian.Uint64(secondKey[:8])
	if result == 1 {
		result = 0
	}
	return result, true, nil
}
func (r *BlockReader) FreezingCfg() ethconfig.BlocksFreezing { return r.sn.Cfg() }

// HasBlockFilesRoTx is a tx (e.g. a temporal tx) that can carry a block-files
// view pinned for its lifetime. BlockFilesRoTx returns nil when it carries none
// — a state-only tx implements this too.
type HasBlockFilesRoTx interface {
	BlockFilesRoTx() *blocksnapshots.View
}
type HasBlockFiles interface {
	DebugBlockFiles() *blocksnapshots.RoSnapshots
}

// view returns tx's pinned block-files view. Block files are only ever read
// through it, so a tx that pins none is a bug at the caller, not a fallback.
func (r *BlockReader) view(tx kv.Getter) *blocksnapshots.View {
	p, ok := tx.(HasBlockFilesRoTx)
	if !ok {
		panic(fmt.Sprintf("block reads require a tx that pins a block-files view, got %T", tx))
	}
	v := p.BlockFilesRoTx()
	if v == nil {
		panic(fmt.Sprintf("block reads require a pinned block-files view, but %T carries none", tx))
	}
	return v
}

// HeaderFromView reads a header from an explicitly supplied block-files view, for
// paths that open their own RoSnapshots instead of reading the ones a tx pins.
// Block files are still only read through a view; this one just isn't tx-carried.
func (r *BlockReader) HeaderFromView(view *blocksnapshots.View, blockHeight uint64) (*types.Header, error) {
	seg, ok := view.Segment(snaptype2.Headers, blockHeight)
	if !ok {
		return nil, nil
	}
	h, _, err := r.headerFromSnapshot(blockHeight, seg, nil)
	return h, err
}

// viewSingleFile returns the segment of type t covering blockNum, from tx's pinned view.
func (r *BlockReader) viewSingleFile(tx kv.Getter, t snaptype.Type, blockNum uint64) (*snapshotsync.VisibleSegment, bool) {
	return r.view(tx).Segment(t, blockNum)
}

// viewType returns type t's segments, from tx's pinned view.
func (r *BlockReader) viewType(tx kv.Getter, t snaptype.Type) []*snapshotsync.VisibleSegment {
	return r.view(tx).Segments(t)
}

func (r *BlockReader) HeaderByNumber(ctx context.Context, tx kv.Getter, blockHeight uint64) (h *types.Header, err error) {
	var dbgPrefix string
	dbgLogs := dbg.Enabled(ctx)
	if dbgLogs {
		dbgPrefix = fmt.Sprintf("[dbg] BlockReader(blocksInView=%d).HeaderByNumber(blk=%d) -> ", r.FrozenBlocksInView(tx), blockHeight)
	}

	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockHeight == 0 || maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
		blockHash, err := rawdb.ReadCanonicalHash(tx, blockHeight)
		if err != nil {
			return nil, err
		}
		// if no canonical marker - still can try read from files
		if blockHash != emptyHash {
			h = rawdb.ReadHeader(tx, blockHash, blockHeight)
			if h != nil {
				return h, nil
			} else if dbgLogs {
				log.Info(dbgPrefix + "not found in db")
			}
		} else if dbgLogs {
			log.Info(dbgPrefix + "canonical hash is empty")
		}
		return nil, nil
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Headers, blockHeight)
	if !ok {
		if dbgLogs {
			log.Info(dbgPrefix + "not found file for such blockHeight")
		}
		return
	}

	h, _, err = r.headerFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return nil, err
	}
	if h == nil {
		if dbgLogs {
			log.Info(dbgPrefix + "got nil from file")
		}
	}
	return h, nil
}

func (r *BlockReader) HeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (*uint64, error) {
	ret := rawdb.ReadHeaderNumber(tx, hash)
	if ret != nil {
		return ret, nil
	}

	h, err := r.HeaderByHash(ctx, tx, hash)
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, nil
	}
	ret = new(uint64)
	*ret = h.Number.Uint64()
	return ret, nil
}

func (r *BlockReader) IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (bool, error) {
	expected, ok, err := r.CanonicalHash(ctx, tx, blockHeight)
	if err != nil {
		return false, err
	}
	return ok && expected == hash, nil
}

// HeaderByHash - will search header in all snapshots starting from recent
func (r *BlockReader) HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (h *types.Header, err error) {
	h, err = rawdb.ReadHeaderByHash(tx, hash)
	if err != nil {
		return nil, err
	}
	if h != nil {
		return h, nil
	}

	segments := r.viewType(tx, snaptype2.Headers)

	buf := make([]byte, 128)
	for _, segment := range slices.Backward(segments) {
		h, err = r.headerFromSnapshotByHash(hash, segment, buf)
		if err != nil {
			return nil, err
		}
		if h != nil {
			break
		}
	}
	return h, nil
}

var emptyHash = common.Hash{}

func (r *BlockReader) CanonicalHash(ctx context.Context, tx kv.Getter, blockHeight uint64) (h common.Hash, ok bool, _ error) {
	var err error
	h, err = rawdb.ReadCanonicalHash(tx, blockHeight)
	if err != nil {
		return emptyHash, false, err
	}
	if h != emptyHash {
		return h, true, nil
	}

	if cached, ok := r.canonicalHashCache.Get(blockHeight); ok {
		return cached, true, nil
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Headers, blockHeight)
	if !ok {
		return h, false, nil
	}

	header, _, err := r.headerFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return h, false, err
	}
	if header == nil {
		return h, false, nil
	}
	h = header.Hash()
	r.canonicalHashCache.Add(blockHeight, h)
	return h, true, nil
}

// frozenHashAt returns the hash of the header the block files hold at
// blockHeight. Segments are indexed by height only, so a positional read there
// can only answer for this one block: callers that decode a body - which
// carries no hash of its own - compare against this before trusting it, and
// fall back to the (hash, height)-keyed db when it does not match. A zero hash
// carries no such constraint and skips the comparison entirely.
func (r *BlockReader) frozenHashAt(tx kv.Getter, blockHeight uint64) (common.Hash, bool, error) {
	seg, ok := r.viewSingleFile(tx, snaptype2.Headers, blockHeight)
	if !ok {
		return emptyHash, false, nil
	}

	h, _, err := r.headerFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return emptyHash, false, err
	}
	if h == nil {
		return emptyHash, false, nil
	}
	return h.Hash(), true, nil
}

// frozenHashMatches reports whether a positional read at blockHeight answers for
// hash. See frozenHashAt.
func (r *BlockReader) frozenHashMatches(tx kv.Getter, hash common.Hash, blockHeight uint64) (bool, error) {
	if hash == emptyHash {
		return true, nil
	}
	frozenHash, ok, err := r.frozenHashAt(tx, blockHeight)
	if err != nil {
		return false, err
	}
	return ok && frozenHash == hash, nil
}

func (r *BlockReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (h *types.Header, err error) {
	//TODO: investigate why code blolow causing getting error `Could not set forkchoice                 app=caplin stage=ForkChoice err="execution Client RPC failed to retrieve ForkChoiceUpdate response, err: unknown ancestor"`
	//maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	//if maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
	//	if tx == nil {
	//		return nil, nil
	//	}
	//	h = rawdb.ReadHeader(tx, hash, blockHeight)
	//	return h, nil
	//}
	if tx != nil {
		h = rawdb.ReadHeader(tx, hash, blockHeight)
		if h != nil {
			return h, nil
		}
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Headers, blockHeight)
	if !ok {
		return
	}

	h, _, err = r.headerFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return h, err
	}
	if h != nil && hash != emptyHash && h.Hash() != hash {
		// The db read above already covered the requested hash, so there is
		// nothing left to fall back to. See frozenHashAt.
		return nil, nil
	}
	return h, nil
}

func (r *BlockReader) BodyWithTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (body *types.Body, err error) {
	return readBody(ctx, r, tx, hash, blockHeight, rawdb.ReadBodyWithTransactions,
		func(body *types.Body, baseUnsafeTxNum types.UnsafeTxNum, txCount uint32, txnSeg *snapshotsync.VisibleSegment, buf []byte) (*types.Body, error) {
			txs, senders, err := r.txsFromSnapshot(baseUnsafeTxNum, txCount, txnSeg, buf, false)
			if err != nil || txs == nil {
				return nil, err
			}
			body.Transactions = txs
			body.SendersToTxs(senders)
			return body, nil
		})
}

// BodyWithRawTransactions is BodyWithTransactions with each transaction left in its binary
// (canonical EIP-2718) encoding instead of decoded.
func (r *BlockReader) BodyWithRawTransactions(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.RawBody, error) {
	var txs [][]byte
	body, err := readStoredTxns(ctx, r, tx, hash, blockHeight, func(txCount uint32) func(stored []byte) error {
		txs = make([][]byte, 0, txCount)
		return func(stored []byte) error {
			txn, err := types.BinaryFromStoredTxn(stored)
			if err != nil {
				return err
			}
			txs = append(txs, bytes.Clone(txn))
			return nil
		}
	})
	if err != nil || body == nil {
		return nil, err
	}
	return &types.RawBody{Transactions: txs, Uncles: body.Uncles, Withdrawals: body.Withdrawals}, nil
}

// readStoredTxns finds the body like readBody and calls each(txCount) once per body read, then
// the function it returns with the stored encoding of each txn; the encoding is only valid during that call.
func readStoredTxns(ctx context.Context, r *BlockReader, tx kv.Getter, hash common.Hash, blockHeight uint64, each func(txCount uint32) func(stored []byte) error) (*types.Body, error) {
	return readBody(ctx, r, tx, hash, blockHeight,
		func(tx kv.Getter, hash common.Hash, blockHeight uint64) (*types.Body, error) {
			body, firstTxId, txCount := rawdb.ReadBody(tx, hash, blockHeight)
			if body == nil {
				return nil, nil
			}
			fn := each(txCount)
			return body, rawdb.ForEachStoredTxn(tx, firstTxId, txCount, func(_ uint32, stored []byte) error {
				return fn(stored)
			})
		},
		func(body *types.Body, baseUnsafeTxNum types.UnsafeTxNum, txCount uint32, txnSeg *snapshotsync.VisibleSegment, buf []byte) (*types.Body, error) {
			fn := each(txCount)
			ok, err := frozenTxns(baseUnsafeTxNum, txCount, txnSeg, buf, func(_ uint32, _, stored []byte) error {
				return fn(stored)
			})
			if err != nil || !ok {
				return nil, err
			}
			return body, nil
		})
}

// readBody finds the body of block hash at blockHeight: in the db through fromDB, or else in the
// block files, where fromFiles reads the txns of the frozen body. It returns nil when neither holds it.
func readBody[B any](ctx context.Context, r *BlockReader, tx kv.Getter, hash common.Hash, blockHeight uint64,
	fromDB func(kv.Getter, common.Hash, uint64) (*B, error),
	fromFiles func(body *types.Body, baseUnsafeTxNum types.UnsafeTxNum, txCount uint32, txnSeg *snapshotsync.VisibleSegment, buf []byte) (*B, error),
) (*B, error) {
	var dbgPrefix string
	dbgLogs := dbg.Enabled(ctx)
	if dbgLogs {
		dbgPrefix = fmt.Sprintf("[dbg] BlockReader(blocksInView=%d).readBody(hash=%x,blk=%d) -> ", r.FrozenBlocksInView(tx), hash, blockHeight)
	}

	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockHeight == 0 || maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
		body, err := fromDB(tx, hash, blockHeight)
		if err != nil {
			return nil, err
		}
		if body != nil {
			return body, nil
		}
		if dbgLogs {
			log.Info(dbgPrefix + "found in db=false")
		}
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Bodies, blockHeight)
	if !ok {
		if dbgLogs {
			log.Info(dbgPrefix + "no bodies file for this block num")
		}
		return nil, nil
	}

	matches, err := r.frozenHashMatches(tx, hash, blockHeight)
	if err != nil {
		return nil, err
	}
	if !matches {
		if dbgLogs {
			log.Info(dbgPrefix + "requested hash is not the block held at this height")
		}
		return fromDB(tx, hash, blockHeight)
	}

	body, baseUnsafeTxNum, txCount, buf, err := r.bodyFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return nil, err
	}

	if body == nil {
		if dbgLogs {
			log.Info(dbgPrefix + "got nil body from file")
		}
		return nil, nil
	}

	txnSeg, ok := r.viewSingleFile(tx, snaptype2.Transactions, blockHeight)
	if !ok {
		if dbgLogs {
			log.Info(dbgPrefix+"no transactions file for this block num", "blocksAvailableInView", maxBlockNumInFiles, "r.sn.BlocksAvailable()", r.sn.BlocksAvailable(), "r.sn.idxMax", r.sn.IndicesMax(), "r.sn.segmetntsMax", r.sn.SegmentsMax())
		}
		return nil, nil
	}

	res, err := fromFiles(body, baseUnsafeTxNum, txCount, txnSeg, buf)
	if err != nil {
		return nil, err
	}
	if dbgLogs {
		if res == nil {
			log.Info(dbgPrefix + "got nil txs from file")
		} else {
			log.Info(dbgPrefix+"got non-nil txs from file", "len(txs)", txCount)
		}
	}
	return res, nil
}

func (r *BlockReader) BodyRlp(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (bodyRlp rlp.RawValue, err error) {
	buf := txnRlpBufPool.Get().(*[]byte)
	items := (*buf)[:0]
	var txns [][]byte
	defer func() {
		*buf = items
		if cap(*buf) <= maxPooledTxnRlp {
			txnRlpBufPool.Put(buf)
		}
	}()
	body, err := readStoredTxns(ctx, r, tx, hash, blockHeight, func(txCount uint32) func(stored []byte) error {
		txns = make([][]byte, 0, txCount)
		return func(stored []byte) error {
			start := len(items)
			var err error
			if items, err = types.AppendRlpFromStoredTxn(items, stored); err != nil {
				return err
			}
			txns = append(txns, items[start:])
			return nil
		}
	})
	if err != nil {
		return nil, err
	}
	if body == nil {
		// A nil body still encodes as an empty list, which a caller cannot tell
		// apart from a block that genuinely holds no transactions.
		return nil, nil
	}
	wireBody := &types.RawBody{Transactions: txns, Uncles: body.Uncles, Withdrawals: body.Withdrawals}
	return rlp.EncodeToBytes(wireBody)
}

func (r *BlockReader) Body(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (body *types.Body, txCount uint32, err error) {
	readFromDB := func() (*types.Body, uint32, error) {
		if tx == nil {
			return nil, 0, nil
		}
		if hash == emptyHash {
			canonicalHash, cerr := rawdb.ReadCanonicalHash(tx, blockHeight)
			if cerr != nil {
				return nil, 0, fmt.Errorf("failed ReadCanonicalHash: %w", cerr)
			}
			if canonicalHash == emptyHash {
				return nil, 0, nil
			}
			hash = canonicalHash
		}
		body, _, txCount := rawdb.ReadBody(tx, hash, blockHeight)
		return body, txCount, nil
	}

	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockHeight == 0 || maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
		return readFromDB()
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Bodies, blockHeight)
	if !ok {
		// Same race the blockWithSenders fall-through handles: tx pinned
		// its file view before retire published the covering .seg; the tx's
		// MVCC DB view still has the block (prune commits after retire).
		return readFromDB()
	}

	matches, err := r.frozenHashMatches(tx, hash, blockHeight)
	if err != nil {
		return nil, 0, err
	}
	if !matches {
		body, _, txCount = rawdb.ReadBody(tx, hash, blockHeight)
		return body, txCount, nil
	}

	body, _, txCount, _, err = r.bodyFromSnapshot(blockHeight, seg, nil)
	if err != nil {
		return nil, 0, err
	}
	return body, txCount, nil
}

func (r *BlockReader) HasSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (bool, error) {
	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockHeight == 0 || maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
		return rawdb.HasSenders(tx, hash, blockHeight)
	}
	matches, err := r.frozenHashMatches(tx, hash, blockHeight)
	if err != nil {
		return false, err
	}
	if !matches {
		return rawdb.HasSenders(tx, hash, blockHeight)
	}
	return true, nil
}

func (r *BlockReader) BlockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (block *types.Block, senders []common.Address, err error) {
	return r.blockWithSenders(ctx, tx, hash, blockHeight, false)
}

// BlockWithSendersAndTxnHashes is BlockWithSenders with the transaction IDs already cached.
func (r *BlockReader) BlockWithSendersAndTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (block *types.Block, senders []common.Address, err error) {
	return r.blockWithSenders(ctx, tx, hash, blockHeight, true)
}

// BlockTxnHashes returns the block without transactions, their IDs in block order
// and the encoded size of the whole block. Only frame transactions need decoding
// to compute their IDs. The block is nil when it is not found.
func (r *BlockReader) BlockTxnHashes(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64) (block *types.Block, txnHashes []common.Hash, size uint64, err error) {
	var encodings *types.TxnEncodings
	txsLen := 0
	body, err := readStoredTxns(ctx, r, tx, hash, blockHeight, func(txCount uint32) func(stored []byte) error {
		encodings = types.NewTxnEncodings(int(txCount))
		return func(stored []byte) error {
			binary, err := types.BinaryFromStoredTxn(stored)
			if err != nil {
				return err
			}
			txsLen += types.TxnLenInBlock(stored)
			return encodings.Add(binary, nil)
		}
	})
	if encodings != nil {
		defer encodings.Release()
	}
	if err != nil || body == nil {
		return nil, nil, 0, err
	}
	h, err := r.Header(ctx, tx, hash, blockHeight)
	if err != nil || h == nil {
		return nil, nil, 0, err
	}
	if h.WithdrawalsHash == nil && len(body.Withdrawals) == 0 {
		body.Withdrawals = nil // see blockWithSenders
	}
	block = types.NewBlockFromStorage(h.Hash(), h, nil, body.Uncles, body.Withdrawals, nil)
	return block, encodings.Hashes(), types.BlockSizeWithTxnsLen(h, txsLen, body.Uncles, body.Withdrawals), nil
}

func (r *BlockReader) CanonicalBodyForStorage(ctx context.Context, tx kv.Getter, blockNum uint64) (*types.BodyForStorage, error) {
	bodySeg, ok := r.viewSingleFile(tx, snaptype2.Bodies, blockNum)
	if !ok {
		hash, ok, err := r.CanonicalHash(ctx, tx, blockNum)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		return rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(blockNum, hash))
	}

	var buf []byte
	b, _, err := r.bodyForStorageFromSnapshot(blockNum, bodySeg, buf)
	return b, err
}

func (r *BlockReader) blockWithSenders(ctx context.Context, tx kv.Getter, hash common.Hash, blockHeight uint64, txnHashes bool) (block *types.Block, senders []common.Address, err error) {
	var dbgPrefix string
	dbgLogs := dbg.Enabled(ctx)
	if dbgLogs {
		dbgPrefix = fmt.Sprintf("[dbg] BlockReader(blocksInView=%d).blockWithSenders(hash=%x,blk=%d) -> ", r.FrozenBlocksInView(tx), hash, blockHeight)
	}

	// readFromDB is the MDBX fallback path. Two callers:
	//   1. Global BlocksAvailable() says the block is past the frozen tip
	//      → the block was never retired, only the DB has it.
	//   2. Global says it should be in .seg but the tx's pinned view
	//      doesn't include the covering .seg file (retire completed after
	//      tx open, tx's file view is stale). The tx's MVCC view still
	//      sees the block in MDBX because prune runs after retire commits
	//      and the tx's snapshot predates prune.
	// BlockByNumber/HeaderByNumber skip ReadCanonicalHash on the strength
	// of the global view and pass emptyHash when they think the block is
	// in files; if the tx's pinned view disagrees and this fallback fires,
	// we must look the hash up here or ReadBlockWithSenders looks under
	// (emptyHash, blockHeight) and returns nil.
	readFromDB := func() (*types.Block, []common.Address, error) {
		if tx == nil {
			if dbgLogs {
				log.Info(dbgPrefix + "RoTx is nil")
			}
			return nil, nil, nil
		}
		if hash == emptyHash {
			canonicalHash, cerr := rawdb.ReadCanonicalHash(tx, blockHeight)
			if cerr != nil {
				return nil, nil, fmt.Errorf("failed ReadCanonicalHash: %w", cerr)
			}
			if canonicalHash == emptyHash {
				return nil, nil, nil
			}
			hash = canonicalHash
		}
		block, senders, err := rawdb.ReadBlockWithSenders(tx, hash, blockHeight, txnHashes)
		if err != nil {
			return nil, nil, err
		}
		if dbgLogs {
			log.Info(dbgPrefix + fmt.Sprintf("found_in_db=%t", block != nil))
		}
		return block, senders, nil
	}

	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockHeight == 0 || maxBlockNumInFiles == 0 || blockHeight > maxBlockNumInFiles {
		return readFromDB()
	}

	if r.sn == nil {
		if dbgLogs {
			log.Info(dbgPrefix + "no files")
		}
		return
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Headers, blockHeight)
	if !ok {
		if dbgLogs {
			log.Info(dbgPrefix + "no header files for this block num — falling through to DB")
		}
		return readFromDB()
	}

	var buf []byte
	h, buf, err := r.headerFromSnapshot(blockHeight, seg, buf)
	if err != nil {
		return nil, nil, err
	}
	if h == nil {
		if dbgLogs {
			log.Info(dbgPrefix + "got nil header from file")
		}
		return
	}
	if hash != emptyHash && h.Hash() != hash {
		// See frozenHashAt: the files answer for h.Hash() only, so the
		// requested block can still be in the db until this height is pruned.
		if dbgLogs {
			log.Info(dbgPrefix + fmt.Sprintf("requested hash does not match header %x held at this height", h.Hash()))
		}
		return rawdb.ReadBlockWithSenders(tx, hash, blockHeight, txnHashes)
	}

	var b *types.Body
	var baseTxnId types.UnsafeTxNum
	var txCount uint32
	bodySeg, ok := r.viewSingleFile(tx, snaptype2.Bodies, blockHeight)
	if !ok {
		if dbgLogs {
			log.Info(dbgPrefix + "no bodies file for this block num — falling through to DB")
		}
		return readFromDB()
	}

	b, baseTxnId, txCount, buf, err = r.bodyFromSnapshot(blockHeight, bodySeg, buf)
	if err != nil {
		return nil, nil, err
	}

	if b == nil {
		if dbgLogs {
			log.Info(dbgPrefix + "got nil body from file")
		}
		return
	}

	var txs []types.Transaction
	if txCount != 0 {
		txnSeg, ok := r.viewSingleFile(tx, snaptype2.Transactions, blockHeight)
		if !ok {
			if dbgLogs {
				log.Info(dbgPrefix + "no transactions file for this block num — falling through to DB")
			}
			return readFromDB()
		}
		txs, senders, err = r.txsFromSnapshot(baseTxnId, txCount, txnSeg, buf, txnHashes)
		if err != nil {
			return nil, nil, err
		}
	}

	if h.WithdrawalsHash == nil && len(b.Withdrawals) == 0 {
		// Hack for Issue 12297
		// Apparently some snapshots have pre-Shapella blocks with empty rather than nil withdrawals
		b.Withdrawals = nil
	}
	block = types.NewBlockFromStorage(h.Hash(), h, txs, b.Uncles, b.Withdrawals, nil)
	if len(senders) != block.Transactions().Len() {
		if dbgLogs {
			log.Info(dbgPrefix + fmt.Sprintf("found block with %d transactions, but %d senders", block.Transactions().Len(), len(senders)))
		}
		return block, senders, nil // no senders is fine - will recover them on the fly
	}
	block.SendersToTxs(senders)
	return block, senders, nil
}

func (r *BlockReader) headerFromSnapshot(blockHeight uint64, sn *snapshotsync.VisibleSegment, buf []byte) (*types.Header, []byte, error) {
	if h, ok := r.headerByNumCache.Get(blockHeight); ok {
		return h, buf, nil
	}

	index := sn.Src().Index()
	if index == nil {
		return nil, buf, nil
	}
	headerOffset := index.OrdinalLookup(blockHeight - index.BaseDataID())
	gg := sn.Src().MakeGetter()
	gg.Reset(headerOffset)
	if !gg.HasNext() {
		return nil, buf, nil
	}
	buf, _ = gg.Next(buf[:0])
	if len(buf) == 0 {
		return nil, buf, nil
	}
	h := &types.Header{}
	if err := rlp.DecodeBytes(buf[1:], h); err != nil {
		return nil, buf, err
	}

	r.headerByNumCache.Add(blockHeight, h)
	return h, buf, nil
}

// headerFromSnapshotByHash - getting header by hash AND ensure that it has correct hash
// because HeaderByHash method will search header in all snapshots - and may request header which doesn't exists
// but because our indices are based on PerfectHashMap, no way to know is given key exists or not, only way -
// to make sure is to fetch it and compare hash
func (r *BlockReader) headerFromSnapshotByHash(hash common.Hash, sn *snapshotsync.VisibleSegment, buf []byte) (*types.Header, error) {
	defer func() {
		if rec := recover(); rec != nil {
			fname := "src=nil"
			if sn.Src() != nil {
				fname = sn.Src().FileName()
			}
			panic(fmt.Errorf("%+v, snapshot: %d-%d fname: %s, trace: %s", rec, sn.From(), sn.To(), fname, dbg.Stack()))
		}
	}() // avoid crash because Erigon's core does many things

	index := sn.Src().Index()

	if index == nil {
		return nil, nil
	}

	reader := recsplit.NewIndexReader(index)
	headerOffset, ok := reader.TwoLayerLookup(hash[:])
	if !ok {
		return nil, nil
	}

	gg := sn.Src().MakeGetter()
	gg.Reset(headerOffset)
	if !gg.HasNext() {
		return nil, nil
	}
	buf, _ = gg.Next(buf[:0])
	if len(buf) > 1 && hash[0] != buf[0] {
		return nil, nil
	}

	h := &types.Header{}
	if err := rlp.DecodeBytes(buf[1:], h); err != nil {
		return nil, err
	}
	if h.Hash() != hash {
		return nil, nil
	}
	return h, nil
}

func (r *BlockReader) bodyFromSnapshot(blockHeight uint64, sn *snapshotsync.VisibleSegment, buf []byte) (*types.Body, types.UnsafeTxNum, uint32, []byte, error) {
	b, buf, err := r.bodyForStorageFromSnapshot(blockHeight, sn, buf)
	if err != nil {
		return nil, 0, 0, buf, err
	}
	if b == nil {
		return nil, 0, 0, buf, nil
	}
	body := new(types.Body)
	body.Uncles = b.Uncles
	body.Withdrawals = b.Withdrawals
	var txCount uint32
	if b.TxCount >= 2 {
		txCount = b.TxCount - 2
	}
	return body, b.BaseUnsafeTxNum.First(), txCount, buf, nil // empty txs in the beginning and end of block
}

func (r *BlockReader) bodyForStorageFromSnapshot(blockHeight uint64, sn *snapshotsync.VisibleSegment, buf []byte) (*types.BodyForStorage, []byte, error) {
	defer func() {
		if rec := recover(); rec != nil {
			panic(fmt.Errorf("%+v, snapshot: %d-%d, trace: %s", rec, sn.From(), sn.To(), dbg.Stack()))
		}
	}() // avoid crash because Erigon's core does many things

	return BodyForStorageFromSnapshot(blockHeight, sn, buf)
}

func BodyForTxnFromSnapshot(blockHeight uint64, sn *snapshotsync.VisibleSegment, buf []byte) (*types.BodyOnlyTxn, []byte, error) {
	index := sn.Src().Index()

	if index == nil {
		return nil, buf, nil
	}

	bodyOffset := index.OrdinalLookup(blockHeight - index.BaseDataID())

	gg := sn.Src().MakeGetter()
	gg.Reset(bodyOffset)
	if !gg.HasNext() {
		return nil, buf, nil
	}
	buf, _ = gg.Next(buf[:0])
	if len(buf) == 0 {
		return nil, buf, nil
	}
	b := &types.BodyOnlyTxn{}
	if err := b.DecodeRLPBytes(buf); err != nil {
		return nil, buf, err
	}

	return b, buf, nil
}

func BodyForStorageFromSnapshot(blockHeight uint64, sn *snapshotsync.VisibleSegment, buf []byte) (*types.BodyForStorage, []byte, error) {
	index := sn.Src().Index()

	if index == nil {
		return nil, buf, nil
	}

	bodyOffset := index.OrdinalLookup(blockHeight - index.BaseDataID())

	gg := sn.Src().MakeGetter()
	gg.Reset(bodyOffset)
	if !gg.HasNext() {
		return nil, buf, nil
	}
	buf, _ = gg.Next(buf[:0])
	if len(buf) == 0 {
		return nil, buf, nil
	}
	b := &types.BodyForStorage{}
	if err := rlp.DecodeBytes(buf, b); err != nil {
		return nil, buf, err
	}

	return b, buf, nil
}

func (r *BlockReader) txsFromSnapshot(baseUnsafeTxNum types.UnsafeTxNum, txCount uint32, txsSeg *snapshotsync.VisibleSegment, buf []byte, txnHashes bool) (txs []types.Transaction, senders []common.Address, err error) {
	txs = make([]types.Transaction, txCount)
	senders = make([]common.Address, txCount)
	var encodings *types.TxnEncodings
	if txnHashes {
		encodings = types.NewTxnEncodings(int(txCount))
		defer encodings.Release()
	}
	ok, err := frozenTxns(baseUnsafeTxNum, txCount, txsSeg, buf, func(i uint32, sender, txRlp []byte) error {
		senders[i].SetBytes(sender)
		var err error
		if txs[i], err = types.DecodeTransaction(txRlp); err != nil {
			return err
		}
		txs[i].SetSender(accounts.InternAddress(senders[i]))
		if txnHashes {
			return encodings.Add(txRlp, txs[i])
		}
		return nil
	})
	if err != nil || !ok {
		return nil, nil, err
	}
	if txnHashes {
		encodings.CacheHashes(txs)
	}
	return txs, senders, nil
}

// frozenTxns calls fn with the sender and the stored encoding of each of txCount frozen txns
// from baseUnsafeTxNum; both slices are only valid during the call. ok is false when the segment does
// not hold them.
func frozenTxns(baseUnsafeTxNum types.UnsafeTxNum, txCount uint32, txsSeg *snapshotsync.VisibleSegment, buf []byte, fn func(i uint32, sender, txn []byte) error) (ok bool, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			panic(fmt.Errorf("%+v, snapshot: %d-%d, trace: %s", rec, txsSeg.From(), txsSeg.To(), dbg.Stack()))
		}
	}() // avoid crash because Erigon's core does many things

	idxTxnHash := txsSeg.Src().Index(snaptype2.Indexes.TxnHash)

	if idxTxnHash == nil {
		return false, nil
	}
	if baseUnsafeTxNum.U64() < idxTxnHash.BaseDataID() {
		return false, fmt.Errorf(".idx file has wrong baseDataID? %d<%d, %s", baseUnsafeTxNum, idxTxnHash.BaseDataID(), txsSeg.Src().FileName())
	}
	if txCount == 0 {
		return true, nil
	}
	txnOffset := idxTxnHash.OrdinalLookup(baseUnsafeTxNum.U64() - idxTxnHash.BaseDataID())
	if txsSeg.Src() == nil {
		return false, nil
	}
	gg := txsSeg.Src().MakeGetter()
	gg.Reset(txnOffset)
	for i := range txCount {
		if !gg.HasNext() {
			return false, nil
		}
		buf, _ = gg.Next(buf[:0])
		if len(buf) < 1+20 {
			return false, fmt.Errorf("segment %s has too short record: len(buf)=%d < 21", txsSeg.Src().FileName(), len(buf))
		}
		if err := fn(i, buf[1:1+20], buf[1+20:]); err != nil {
			return false, err
		}
	}
	return true, nil
}

// txnRlpByID returns the sender and the stored encoding of a frozen transaction, or nils when it is missing.
// Both alias grown, the buffer after gg.Next.
func txnRlpByID(id types.UnsafeTxNum, sn *snapshotsync.VisibleSegment, buf []byte) (sender, txnRlp, grown []byte) {
	idxTxnHash := sn.Src().Index(snaptype2.Indexes.TxnHash)

	offset := idxTxnHash.OrdinalLookup(id.U64() - idxTxnHash.BaseDataID())
	gg := sn.Src().MakeGetter()
	gg.Reset(offset)
	if !gg.HasNext() {
		return nil, nil, buf
	}
	buf, _ = gg.Next(buf[:0])
	if len(buf) < 1+20 { // a system transaction without data is an empty word
		return nil, nil, buf
	}
	return buf[1 : 1+20], buf[1+20:], buf
}

func (r *BlockReader) txnByHash(txnHash common.Hash, view *blocksnapshots.View) (uint64, uint64, bool, error) {
	var buf []byte
	for _, sn := range slices.Backward(view.Segments(snaptype2.Transactions)) {
		idxTxnHash := sn.Src().Index(snaptype2.Indexes.TxnHash)
		if idxTxnHash == nil {
			continue
		}

		reader := recsplit.NewIndexReader(idxTxnHash)
		txNumInFile, ok := reader.Lookup(txnHash[:])
		if !ok {
			continue
		}
		offset := idxTxnHash.OrdinalLookup(txNumInFile)
		gg := sn.Src().MakeGetter()
		gg.Reset(offset)
		// first byte txnHash check - reducing false-positives 256 times. Allows don't store and don't calculate full hash of entity - when checking many snapshots.
		if !gg.MatchPrefix([]byte{txnHash[0]}) {
			continue
		}
		buf, _ = gg.Next(buf[:0])
		txnRlp := buf[1+20:]
		hash, err := types.TransactionHashFromEncoding(txnRlp)
		if err != nil {
			return 0, 0, false, err
		}
		// final txnHash check  - completely avoid false-positives
		if hash != txnHash {
			continue
		}

		txNum := idxTxnHash.BaseDataID() + txNumInFile
		blockNum, ok, err := blockNumInBodies(view.Bodies(), r.txNumCache, txNum)
		if err != nil {
			return 0, 0, false, err
		}
		if !ok { // the view has no bodies for the txn's block
			return 0, 0, false, nil
		}
		return blockNum, txNum, true, nil
	}

	return 0, 0, false, nil
}

// TxnByIdxInBlock returns the i-th transaction of the block, excluding the
// system transactions at the block boundaries. ok is false when the block or
// that transaction does not exist.
func (r *BlockReader) TxnByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, txIdxInBlock int) (types.Transaction, bool, error) {
	sender, txnRlp, err := r.txnRlpByIdxInBlock(ctx, tx, blockNum, txIdxInBlock, true)
	if err != nil || txnRlp == nil {
		return nil, false, err
	}
	txn, err := types.DecodeTransaction(txnRlp)
	if err != nil {
		return nil, false, err
	}
	if sender != nil {
		txn.SetSender(accounts.InternAddress(*(*common.Address)(sender))) // see: https://tip.golang.org/ref/spec#Conversions_from_slice_to_array_pointer
	}
	return txn, true, nil
}

var txnRlpBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 16*1024); return &b }}

// maxPooledTxnRlp bounds what one pooled buffer keeps alive after an outlier transaction.
const maxPooledTxnRlp = 256 * 1024

// TxnHashByIdxInBlock returns the ID of the i-th transaction from its stored encoding.
// txNum must be the txNum of the i-th transaction: for a block in files it alone selects the transaction.
func (r *BlockReader) TxnHashByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum, txNum uint64, txIdxInBlock int) (common.Hash, bool, error) {
	var txnRlp []byte
	if seg, ok := r.frozenTxnSegment(tx, blockNum, txNum, txIdxInBlock); ok {
		buf := txnRlpBufPool.Get().(*[]byte)
		defer func() {
			if cap(*buf) <= maxPooledTxnRlp {
				txnRlpBufPool.Put(buf)
			}
		}()
		_, txnRlp, *buf = txnRlpByID(types.UnsafeTxNum(txNum), seg, *buf)
	} else {
		var err error
		if _, txnRlp, err = r.txnRlpByIdxInBlock(ctx, tx, blockNum, txIdxInBlock, false); err != nil {
			return common.Hash{}, false, err
		}
	}
	if txnRlp == nil {
		return common.Hash{}, false, nil
	}
	hash, err := types.TransactionHashFromEncoding(txnRlp)
	return hash, err == nil, err
}

// frozenTxnSegment returns the transactions file holding txNum of a frozen block. Block files use
// the canonical txNum as transaction id, so the transaction is found without reading the body.
// A negative index (system transaction) keeps the body path.
func (r *BlockReader) frozenTxnSegment(tx kv.Getter, blockNum, txNum uint64, txIdxInBlock int) (*snapshotsync.VisibleSegment, bool) {
	if txIdxInBlock < 0 || blockNum == 0 || blockNum > r.FrozenBlocksInView(tx) {
		return nil, false
	}
	seg, ok := r.viewSingleFile(tx, snaptype2.Transactions, blockNum)
	if !ok {
		return nil, false
	}
	idx := seg.Src().Index(snaptype2.Indexes.TxnHash)
	if idx == nil || txNum < idx.BaseDataID() || txNum >= idx.BaseDataID()+idx.KeyCount() {
		return nil, false
	}
	return seg, true
}

// txnRlpByIdxInBlock returns the stored sender, nil when there is none, and the stored encoding
// of the i-th transaction; the encoding is nil when the block or that transaction does not exist.
func (r *BlockReader) txnRlpByIdxInBlock(ctx context.Context, tx kv.Getter, blockNum uint64, txIdxInBlock int, withSender bool) ([]byte, []byte, error) {
	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if blockNum == 0 || maxBlockNumInFiles == 0 || blockNum > maxBlockNumInFiles {
		canonicalHash, ok, err := r.CanonicalHash(ctx, tx, blockNum)
		if err != nil || !ok {
			return nil, nil, err
		}
		txnRlp, err := rawdb.TxnRlpByIdxInBlock(tx, canonicalHash, blockNum, txIdxInBlock)
		if err != nil || txnRlp == nil || !withSender {
			return nil, txnRlp, err
		}
		senders, err := tx.GetOne(kv.Senders, dbutils.BlockBodyKey(blockNum, canonicalHash))
		if err != nil || len(senders) < (txIdxInBlock+1)*length.Addr {
			return nil, txnRlp, err
		}
		return senders[txIdxInBlock*length.Addr : (txIdxInBlock+1)*length.Addr], txnRlp, nil
	}

	seg, ok := r.viewSingleFile(tx, snaptype2.Bodies, blockNum)
	if !ok {
		return nil, nil, nil
	}

	b, _, err := BodyForTxnFromSnapshot(blockNum, seg, nil)
	if err != nil || b == nil {
		return nil, nil, err
	}

	// if block has no transactions, or requested txNum out of non-system transactions length
	if b.TxCount == 2 || txIdxInBlock < 0 || txIdxInBlock >= int(b.TxCount-2) {
		return nil, nil, nil
	}

	txnSeg, ok := r.viewSingleFile(tx, snaptype2.Transactions, blockNum)
	if !ok {
		return nil, nil, nil
	}
	sender, txnRlp, _ := txnRlpByID(b.BaseUnsafeTxNum.At(txIdxInBlock), txnSeg, nil)
	return sender, txnRlp, nil
}

// TxnLookup - find blockNumber and unsafe txNum by txnHash
func (r *BlockReader) TxnLookup(_ context.Context, tx kv.Tx, txnHash common.Hash) (blockNum uint64, txNum uint64, ok bool, err error) {
	blockNumPointer, txNumPointer, err := rawdb.ReadTxLookupEntry(tx, txnHash)
	if err != nil {
		return 0, 0, false, err
	}

	if blockNumPointer != nil && txNumPointer != nil {
		return *blockNumPointer, *txNumPointer, true, nil
	}

	return r.txnByHash(txnHash, r.view(tx))
}

func (r *BlockReader) FirstTxnNumNotInSnapshots(tx kv.Getter) uint64 {
	segs := r.view(tx).Segments(snaptype2.Transactions)
	if len(segs) == 0 {
		return 0
	}
	last := segs[len(segs)-1].Src()
	if last == nil {
		return 0
	}
	return last.Index(snaptype2.Indexes.TxnHash).BaseDataID() + uint64(last.Count())
}

func (r *BlockReader) IterateFrozenBodies(tx kv.Getter, f func(blockNum, baseTxNum, txCount uint64) error) error {
	for _, sn := range r.view(tx).Bodies() {
		if err := func() error {
			defer sn.Src().MadvSequential().DisableReadAhead()

			var buf []byte
			g := sn.Src().MakeGetter()
			blockNum := sn.From()
			var b types.BodyOnlyTxn
			for g.HasNext() {
				buf, _ = g.Next(buf[:0])
				if err := b.DecodeRLPBytes(buf); err != nil {
					return err
				}
				if err := f(blockNum, b.BaseUnsafeTxNum.U64(), uint64(b.TxCount)); err != nil {
					return err
				}
				blockNum++
			}
			return nil
		}(); err != nil {
			return err
		}
	}
	return nil
}

func (r *BlockReader) IntegrityTxnID(ctx context.Context, tx kv.Getter, failFast bool) error {
	defer log.Info("[integrity] BlocksTxnID done")
	view := r.view(tx)

	var expectedFirstUnsafeTxNum uint64
	for i, snb := range view.Bodies() {
		if i%1000 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if snb.Src() == nil {
			continue
		}
		firstBlockNum := snb.Src().Index().BaseDataID()
		sn, _ := view.TxsSegment(firstBlockNum)
		if sn == nil || sn.Src() == nil {
			err := fmt.Errorf("[integrity] BlocksTxnID: missing txs segment for bn=%d", firstBlockNum)
			if failFast {
				return err
			}
			log.Error(err.Error())
			continue
		}
		b, _, err := BodyForTxnFromSnapshot(firstBlockNum, snb, nil)
		if err != nil {
			return err
		}
		if b.BaseUnsafeTxNum.U64() != expectedFirstUnsafeTxNum {
			err := fmt.Errorf("[integrity] BlocksTxnID: bn=%d, baseID=%d, cnt=%d, expectedFirstUnsafeTxNum=%d", firstBlockNum, b.BaseUnsafeTxNum, sn.Src().Count(), expectedFirstUnsafeTxNum)
			if failFast {
				return err
			} else {
				log.Error(err.Error())
			}
		}
		expectedFirstUnsafeTxNum += uint64(sn.Src().Count())
	}
	return nil
}

func (r *BlockReader) BadHeaderNumber(ctx context.Context, tx kv.Getter, hash common.Hash) (blockHeight *uint64, err error) {
	return rawdb.ReadBadHeaderNumber(tx, hash)
}

func (r *BlockReader) BlockByNumber(ctx context.Context, tx kv.Tx, number uint64) (*types.Block, error) {
	hash := emptyHash
	maxBlockNumInFiles := r.FrozenBlocksInView(tx)
	if number == 0 || maxBlockNumInFiles == 0 || number > maxBlockNumInFiles {
		var err error
		hash, err = rawdb.ReadCanonicalHash(tx, number)
		if err != nil {
			return nil, fmt.Errorf("failed ReadCanonicalHash: %w", err)
		}
		if hash == emptyHash {
			return nil, nil
		}
	}
	block, _, err := r.BlockWithSenders(ctx, tx, hash, number)
	return block, err
}

func (r *BlockReader) BlockByHash(ctx context.Context, tx kv.Tx, hash common.Hash) (*types.Block, error) {
	number, err := r.HeaderNumber(ctx, tx, hash)
	if err != nil {
		return nil, fmt.Errorf("failed HeaderNumber: %w", err)
	}
	if number == nil {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(ctx, tx, hash, *number)
	return block, err
}

func (r *BlockReader) CurrentBlock(tx kv.Tx) (*types.Block, error) {
	headHash := rawdb.ReadHeadBlockHash(tx)
	headNumber, err := r.HeaderNumber(context.Background(), tx, headHash)
	if err != nil {
		return nil, fmt.Errorf("failed HeaderNumber: %w", err)
	}
	if headNumber == nil {
		return nil, nil
	}
	canonicalHash, ok, err := r.CanonicalHash(context.Background(), tx, *headNumber)
	if err != nil {
		return nil, fmt.Errorf("failed CanonicalHash: %w", err)
	}
	if !ok || canonicalHash != headHash {
		return nil, nil
	}
	block, _, err := r.BlockWithSenders(context.Background(), tx, headHash, *headNumber)
	return block, err
}

func (r *BlockReader) RawTransactions(ctx context.Context, tx kv.Getter, fromBlock, toBlock uint64) (txs [][]byte, err error) {
	return rawdb.RawTransactionsRange(tx, fromBlock, toBlock)
}

func (r *BlockReader) ReadAncestor(tx kv.Getter, hash common.Hash, number, ancestor uint64, maxNonCanonical *uint64) (common.Hash, uint64) {
	if ancestor > number {
		return common.Hash{}, 0
	}
	if ancestor == 1 {
		header, err := r.Header(context.Background(), tx, hash, number)
		if err != nil {
			panic(err)
		}
		// in this case it is cheaper to just read the header
		if header != nil {
			return header.ParentHash, number - 1
		}
		return common.Hash{}, 0
	}
	for ancestor != 0 {
		h, ok, err := r.CanonicalHash(context.Background(), tx, number)
		if err != nil {
			panic(err)
		}
		if ok && h == hash {
			ancestorHash, ok1, err := r.CanonicalHash(context.Background(), tx, number-ancestor)
			if err != nil {
				panic(err)
			}
			h, ok2, err := r.CanonicalHash(context.Background(), tx, number)
			if err != nil {
				panic(err)
			}
			if ok1 && ok2 && h == hash {
				number -= ancestor
				return ancestorHash, number
			}
		}
		if *maxNonCanonical == 0 {
			return common.Hash{}, 0
		}
		*maxNonCanonical--
		ancestor--
		header, err := r.Header(context.Background(), tx, hash, number)
		if err != nil {
			panic(err)
		}
		if header == nil {
			return common.Hash{}, 0
		}
		hash = header.ParentHash
		number--
	}
	return hash, number
}

// ---- Data Integrity part ----

func (r *BlockReader) ensureHeaderNumber(n uint64, seg *snapshotsync.VisibleSegment) error {
	h, _, err := r.headerFromSnapshot(n, seg, nil)
	if err != nil {
		return err
	}
	if h == nil {
		return fmt.Errorf("ensureHeaderNumber: not found header: %d", n)
	}
	if h.Number.Uint64() != n {
		return fmt.Errorf("ensureHeaderNumber: requested header: %d, got: %d", n, h.Number.Uint64())
	}
	return nil
}

func (r *BlockReader) Integrity(ctx context.Context, tx kv.Getter) error {
	view := r.view(tx)
	for _, seg := range view.Headers() {
		if err := r.ensureHeaderNumber(seg.From(), seg); err != nil {
			return err
		}
		if err := r.ensureHeaderNumber(seg.To()-1, seg); err != nil {
			return err
		}
	}
	return nil
}

func (r *BlockReader) TxnumReader() rawdbv3.TxNumsReader {
	if r == nil {
		// tests
		return rawdbv3.TxNums.WithCustomReadTxNumFunc(TxBlockIndexFromBlockReader(nil))
	}
	return r.txNumsReader
}

func (r *BlockReader) BlockForTxNum(ctx context.Context, tx kv.Tx, txnNum uint64) (blockNum uint64, ok bool, err error) {
	return r.TxnumReader().FindBlockNum(ctx, tx, txnNum)
}

func TxBlockIndexFromBlockReader(r dbservices.FullBlockReader) rawdbv3.TxBlockIndex {
	return &txBlockIndexWithBlockReader{r: r}
}

// bodiesTxns returns the first txNum and the txn count of a block in bodies.
func bodiesTxns(bodies *snapshotsync.VisibleSegment) func(blockNum uint64) (types.UnsafeTxNum, uint32, error) {
	var g *seg.Getter
	var buf []byte
	return func(blockNum uint64) (types.UnsafeTxNum, uint32, error) {
		index := bodies.Src().Index()
		if index == nil {
			return 0, 0, fmt.Errorf("no index for bodies.seg(%d-%d)", bodies.From(), bodies.To())
		}
		if g == nil {
			g = bodies.Src().MakeGetter()
		}
		g.Reset(index.OrdinalLookup(blockNum - index.BaseDataID()))
		if !g.HasNext() {
			return 0, 0, fmt.Errorf("empty block: %d in file bodies.seg(%d-%d)", blockNum, bodies.From(), bodies.To())
		}
		buf, _ = g.Next(buf[:0])
		baseUnsafeTxNum, txCount, err := types.DecodeOnlyTxMetadataFromBody(buf)
		if err != nil {
			return 0, 0, fmt.Errorf("block %d in file bodies.seg(%d-%d): %w", blockNum, bodies.From(), bodies.To(), err)
		}
		return baseUnsafeTxNum, txCount, nil
	}
}

// bodiesMaxTxNum returns the last txNum of a block in bodies.
func bodiesMaxTxNum(bodies *snapshotsync.VisibleSegment) GetMaxTxNum {
	txns := bodiesTxns(bodies)
	return func(blockNum uint64) (uint64, error) {
		baseUnsafeTxNum, txCount, err := txns(blockNum)
		return baseUnsafeTxNum.U64() + uint64(txCount) - 1, err
	}
}

type txBlockIndexWithBlockReader struct {
	r dbservices.FullBlockReader
}

func (t *txBlockIndexWithBlockReader) MaxTxNum(ctx context.Context, tx kv.Tx, c kv.Cursor, blockNum uint64) (maxTxNum uint64, ok bool, err error) {
	maxTxNum, ok, err = rawdbv3.DefaultTxBlockIndexInstance.MaxTxNum(ctx, tx, c, blockNum)
	if err != nil {
		return
	}
	r := t.r
	if ok || r == nil {
		return
	}
	// Only snapshot bodies use canonical txNums. MDBX body IDs also count side forks.
	if br, local := r.(*BlockReader); local {
		bodySeg, found := br.viewSingleFile(tx, snaptype2.Bodies, blockNum)
		if !found {
			return 0, false, nil
		}
		b, _, err := BodyForTxnFromSnapshot(blockNum, bodySeg, nil)
		if err != nil || b == nil {
			return 0, false, err
		}
		return b.BaseUnsafeTxNum.U64() + uint64(b.TxCount) - 1, true, nil
	}
	frozen, observed := r.FrozenBlocksObserved()
	if !observed {
		return 0, false, fmt.Errorf("cannot resolve txNum for block %d: remote frozen range is unknown", blockNum)
	}
	if frozen == 0 || blockNum > frozen {
		return 0, false, nil
	}
	b, err := r.CanonicalBodyForStorage(ctx, tx, blockNum)
	if err != nil {
		return 0, false, err
	}
	if b == nil {
		return 0, false, nil
	}
	ret := b.BaseUnsafeTxNum.U64() + uint64(b.TxCount) - 1
	return ret, true, nil
}

func (t *txBlockIndexWithBlockReader) BlockNumber(ctx context.Context, tx kv.Tx, txNum uint64) (blockNum uint64, ok bool, err error) {
	br, isBlockReader := t.r.(*BlockReader)
	if !isBlockReader {
		return t.r.BlockForTxNum(ctx, tx, txNum)
	}
	blockNum, ok, err = blockNumInBodies(br.view(tx).Bodies(), br.txNumCache, txNum)
	if err != nil || ok {
		return blockNum, ok, err
	}
	return rawdbv3.DefaultTxBlockIndexInstance.BlockNumber(ctx, tx, txNum)
}

// blockNumInBodies returns the block of txNum; ok is false when the bodies files do not cover txNum.
func blockNumInBodies(bodies []*snapshotsync.VisibleSegment, cache *BlockTxNumLookupCache, txNum uint64) (blockNum uint64, ok bool, err error) {
	i := sort.Search(len(bodies), func(i int) bool {
		if err != nil {
			return true
		}
		var maxTxNum uint64
		maxTxNum, err = cache.GetLastMaxTxNum(bodies[i].Range, bodiesMaxTxNum(bodies[i]))
		return err != nil || maxTxNum >= txNum
	})
	if err != nil || i == len(bodies) {
		return 0, false, err
	}
	seg := bodies[i]
	blockNum, err = cache.Find(seg.Range, txNum, bodiesMaxTxNum(seg))
	if err != nil {
		return 0, false, err
	}
	if blockNum >= seg.To() {
		return 0, false, fmt.Errorf("blockNumInBodies: not found block: %d in file (%d-%d), searching for %d", blockNum, seg.From(), seg.To(), txNum)
	}
	if i == 0 && blockNum == seg.From() { // Find answers the first block for any txNum before it
		baseUnsafeTxNum, _, err := bodiesTxns(seg)(blockNum)
		if err != nil {
			return 0, false, err
		}
		if txNum < baseUnsafeTxNum.U64() {
			return 0, false, nil
		}
	}
	return blockNum, true, nil
}
