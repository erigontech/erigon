// Copyright 2018 The go-ethereum Authors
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

package rawdb

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/rawdb/utils"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// ReadCanonicalHash retrieves the hash assigned to a canonical block number.
func ReadCanonicalHash(db kv.Getter, number uint64) (common.Hash, error) {
	data, err := db.GetOne(kv.HeaderCanonical, hexutil.EncodeTs(number))
	if err != nil {
		return common.Hash{}, fmt.Errorf("failed ReadCanonicalHash: %w, number=%d", err, number)
	}
	if len(data) == 0 {
		return common.Hash{}, nil
	}
	return common.BytesToHash(data), nil
}

// WriteCanonicalHash stores the hash assigned to a canonical block number.
func WriteCanonicalHash(db kv.Putter, hash common.Hash, number uint64) error {
	if err := db.Put(kv.HeaderCanonical, hexutil.EncodeTs(number), hash[:]); err != nil {
		return fmt.Errorf("failed to store number to hash mapping: %w", err)
	}
	return nil
}

// TruncateCanonicalHash removes all the number to hash canonical mapping from block number N
// Mark chain as bad feature:
//   - BadBlock must be not available by hash
//   - but available by hash+num - if read num from kv.BadHeaderNumber table
//   - prune blocks: must delete Canonical/NonCanonical/BadBlocks also
func TruncateCanonicalHash(tx kv.RwTx, blockFrom uint64, markChainAsBad bool) error {
	if err := tx.ForEach(kv.HeaderCanonical, hexutil.EncodeTs(blockFrom), func(blockNumBytes, blockHash []byte) error {
		if markChainAsBad {
			if err := tx.Delete(kv.HeaderNumber, blockHash); err != nil {
				return err
			}
			if err := tx.Put(kv.BadHeaderNumber, blockHash, blockNumBytes); err != nil {
				return err
			}

			bheapMu.Lock()
			if bheapCache != nil {
				heap.Push(bheapCache, &utils.BlockId{Number: binary.BigEndian.Uint64(blockNumBytes), Hash: common.BytesToHash(blockHash)})
			}
			bheapMu.Unlock()
		}
		return tx.Delete(kv.HeaderCanonical, blockNumBytes)
	}); err != nil {
		return fmt.Errorf("TruncateCanonicalHash: %w", err)
	}
	return nil
}

/* latest bad blocks start */
var (
	bheapCache utils.ExtendedHeap
	bheapMu    sync.RWMutex
)

// ErrBadBlockCacheEmptyAfterReset is returned when a just-completed reset finds bheapCache nil
// again by the time it re-reads it: a concurrent ResetBadBlockCache call raced in and cleared it
// on its own failure first. Retrying (a fresh call) resolves it; it is not expected to recur.
var ErrBadBlockCacheEmptyAfterReset = errors.New("bad block cache: reset reported success but cache is still empty")

func GetLatestBadBlocks(tx kv.Tx) ([]*types.Block, error) {
	cache, err := latestBadBlockCache(tx)
	if err != nil {
		return nil, err
	}

	// cache is not immutable once published: TruncateCanonicalHash pushes into the
	// live bheapCache under bheapMu.Lock(), so SortedValues' iteration over the
	// heap's slice needs the same lock held to avoid racing that mutation.
	bheapMu.RLock()
	blockIds := cache.SortedValues()
	bheapMu.RUnlock()
	blocks := make([]*types.Block, len(blockIds))
	for i, blockId := range blockIds {
		block, err := ReadBlock(tx, blockId.Hash, blockId.Number)
		if err != nil {
			return nil, err
		}
		blocks[i] = block
	}

	return blocks, nil
}

// latestBadBlockCache returns the loaded heap, initializing it first if needed.
// The returned reference stays valid even if a concurrent ResetBadBlockCache
// call later replaces or clears bheapCache.
func latestBadBlockCache(tx kv.Tx) (utils.ExtendedHeap, error) {
	bheapMu.RLock()
	cache := bheapCache
	bheapMu.RUnlock()
	if cache != nil {
		return cache, nil
	}

	if err := ResetBadBlockCache(tx, 100); err != nil {
		return nil, err
	}

	bheapMu.RLock()
	cache = bheapCache
	bheapMu.RUnlock()
	if cache == nil {
		return nil, ErrBadBlockCacheEmptyAfterReset
	}
	return cache, nil
}

// mainly for testing purposes
func ResetBadBlockCache(tx kv.Tx, limit int) error {
	// Built privately so a concurrent GetLatestBadBlocks never observes a
	// partially-loaded heap; bheapCache is only ever touched once, atomically,
	// once the load has fully succeeded or failed.
	newCache := utils.NewBlockMaxHeap(limit)
	if err := tx.ForEach(kv.BadHeaderNumber, nil, func(blockHash, blockNumBytes []byte) error {
		heap.Push(newCache, &utils.BlockId{Number: binary.BigEndian.Uint64(blockNumBytes), Hash: common.BytesToHash(blockHash)})
		return nil
	}); err != nil {
		// drop the stale cache, otherwise a reader would see the old value as still fresh
		bheapMu.Lock()
		bheapCache = nil
		bheapMu.Unlock()
		return err
	}

	bheapMu.Lock()
	bheapCache = newCache
	bheapMu.Unlock()
	return nil
}

/* latest bad blocks end */

// ReadHeaderNumber returns the header number assigned to a hash.
func ReadHeaderNumber(db kv.Getter, hash common.Hash) *uint64 {
	data, err := db.GetOne(kv.HeaderNumber, hash[:])
	if err != nil {
		log.Error("ReadHeaderNumber failed", "err", err)
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) != 8 {
		log.Error("ReadHeaderNumber got wrong data len", "len", len(data))
		return nil
	}
	number := binary.BigEndian.Uint64(data)
	return &number
}

func ReadBadHeaderNumber(db kv.Getter, hash common.Hash) (*uint64, error) {
	data, err := db.GetOne(kv.BadHeaderNumber, hash[:])
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	if len(data) != 8 {
		return nil, fmt.Errorf("ReadHeaderNumber got wrong data len: %d", len(data))
	}
	number := binary.BigEndian.Uint64(data)
	return &number, nil
}

// WriteHeaderNumber stores the hash->number mapping.
func WriteHeaderNumber(db kv.Putter, hash common.Hash, number uint64) error {
	if err := db.Put(kv.HeaderNumber, hash[:], hexutil.EncodeTs(number)); err != nil {
		return err
	}
	return nil
}

// ReadHeadHeaderHash retrieves the hash of the current canonical head header.
// It is updated in stage_headers, updateForkChoice.
// See: ReadHeadBlockHash
func ReadHeadHeaderHash(db kv.Getter) common.Hash {
	data, err := db.GetOne(kv.HeadHeaderKey, []byte(kv.HeadHeaderKey))
	if err != nil {
		log.Error("ReadHeadHeaderHash failed", "err", err)
	}
	if len(data) == 0 {
		return common.Hash{}
	}
	return common.BytesToHash(data)
}

// WriteHeadHeaderHash stores the hash of the current canonical head header.
// It is updated in stage_headers, updateForkChoice.
// See: WriteHeadBlockHash
func WriteHeadHeaderHash(db kv.Putter, hash common.Hash) error {
	if err := db.Put(kv.HeadHeaderKey, []byte(kv.HeadHeaderKey), hash[:]); err != nil {
		return fmt.Errorf("failed to store last header's hash: %w", err)
	}
	return nil
}

// ReadHeadBlockHash retrieves the hash of the current canonical head header for which its block body is known.
// It is updated in stage_finish.
// See: kv.HeadBlockKey
func ReadHeadBlockHash(db kv.Getter) common.Hash {
	data, err := db.GetOne(kv.HeadBlockKey, []byte(kv.HeadBlockKey))
	if err != nil {
		log.Error("ReadHeadBlockHash failed", "err", err)
	}
	if len(data) == 0 {
		return common.Hash{}
	}
	return common.BytesToHash(data)
}

// WriteHeadBlockHash stores the hash of the current canonical head header for which its block body is known.
// It is updated in stage_finish.
// See: kv.HeadBlockKey
func WriteHeadBlockHash(db kv.Putter, hash common.Hash) {
	if err := db.Put(kv.HeadBlockKey, []byte(kv.HeadBlockKey), hash[:]); err != nil {
		log.Crit("Failed to store last block's hash", "err", err)
	}
}

// ReadForkchoiceHead retrieves headBlockHash from the last Engine API forkChoiceUpdated.
func ReadForkchoiceHead(db kv.Getter) common.Hash {
	data, err := db.GetOne(kv.LastForkchoice, []byte("headBlockHash"))
	if err != nil {
		log.Error("ReadForkchoiceHead failed", "err", err)
	}
	if len(data) == 0 {
		return common.Hash{}
	}
	return common.BytesToHash(data)
}

// WriteForkchoiceHead stores headBlockHash from the last Engine API forkChoiceUpdated.
func WriteForkchoiceHead(db kv.Putter, hash common.Hash) {
	if err := db.Put(kv.LastForkchoice, []byte("headBlockHash"), hash[:]); err != nil {
		log.Crit("Failed to store head block hash", "err", err)
	}
}

// ReadForkchoiceSafe retrieves safeBlockHash from the last Engine API forkChoiceUpdated.
func ReadForkchoiceSafe(db kv.Getter) common.Hash {
	data, err := db.GetOne(kv.LastForkchoice, []byte("safeBlockHash"))
	if err != nil {
		log.Error("ReadForkchoiceSafe failed", "err", err)
		return common.Hash{}
	}

	if len(data) == 0 {
		return common.Hash{}
	}

	return common.BytesToHash(data)
}

// WriteForkchoiceSafe stores safeBlockHash from the last Engine API forkChoiceUpdated.
func WriteForkchoiceSafe(db kv.Putter, hash common.Hash) {
	if err := db.Put(kv.LastForkchoice, []byte("safeBlockHash"), hash[:]); err != nil {
		log.Crit("Failed to store safe block hash", "err", err)
	}
}

// ReadForkchoiceFinalized retrieves finalizedBlockHash from the last Engine API forkChoiceUpdated.
func ReadForkchoiceFinalized(db kv.Getter) common.Hash {
	data, err := db.GetOne(kv.LastForkchoice, []byte("finalizedBlockHash"))
	if err != nil {
		log.Error("ReadForkchoiceFinalize failed", "err", err)
		return common.Hash{}
	}

	if len(data) == 0 {
		return common.Hash{}
	}

	return common.BytesToHash(data)
}

func ReadForkchoiceFinalizedNum(db kv.Getter) uint64 {
	h := ReadForkchoiceFinalized(db)
	if h == (common.Hash{}) {
		return 0
	}
	n := ReadHeaderNumber(db, h)
	if n == nil {
		return 0
	}
	return *n
}

// WriteForkchoiceFinalized stores finalizedBlockHash from the last Engine API forkChoiceUpdated.
func WriteForkchoiceFinalized(db kv.Putter, hash common.Hash) {
	if err := db.Put(kv.LastForkchoice, []byte("finalizedBlockHash"), hash[:]); err != nil {
		log.Crit("Failed to safe finalized block hash", "err", err)
	}
}

// ReadHeaderRLP retrieves a block header in its raw RLP database encoding.
func ReadHeaderRLP(db kv.Getter, hash common.Hash, number uint64) rlp.RawValue {
	data, err := db.GetOne(kv.Headers, dbutils.HeaderKey(number, hash))
	if err != nil {
		log.Error("ReadHeaderRLP failed", "err", err)
	}
	return data
}

// ReadHeader retrieves the block header corresponding to the hash.
func ReadHeader(db kv.Getter, hash common.Hash, number uint64) *types.Header {
	data := ReadHeaderRLP(db, hash, number)
	if len(data) == 0 {
		return nil
	}
	header := new(types.Header)
	if err := rlp.DecodeBytes(data, header); err != nil {
		log.Error("Invalid block header RLP", "hash", hash, "number", number, "err", err)
		return nil
	}
	return types.NewHeaderFromStorage(hash, header)
}

func ReadCurrentBlockNumber(db kv.Getter) *uint64 {
	headHash := ReadHeadHeaderHash(db)
	return ReadHeaderNumber(db, headHash)
}

// ReadCurrentHeader reads the current canonical head header.
// It is updated in stage_headers, updateForkChoice.
// See: ReadHeadHeaderHash, ReadCurrentHeaderHavingBody
func ReadCurrentHeader(db kv.Getter) *types.Header {
	headHash := ReadHeadHeaderHash(db)
	headNumber := ReadHeaderNumber(db, headHash)
	if headNumber == nil {
		return nil
	}
	return ReadHeader(db, headHash, *headNumber)
}

// ReadCurrentHeaderHavingBody reads the current canonical head header for which its block body is known.
// It is updated in stage_finish.
// See: ReadHeadBlockHash, ReadCurrentHeader
func ReadCurrentHeaderHavingBody(db kv.Getter) *types.Header {
	headHash := ReadHeadBlockHash(db)
	headNumber := ReadHeaderNumber(db, headHash)
	if headNumber == nil {
		return nil
	}
	return ReadHeader(db, headHash, *headNumber)
}

func ReadHeadersByNumber(db kv.Tx, number uint64) (res []*types.Header, err error) {
	prefix := hexutil.EncodeTs(number)
	kvs, err := db.Prefix(kv.Headers, prefix)
	if err != nil {
		return nil, err
	}
	defer kvs.Close()
	for kvs.HasNext() {
		k, v, err := kvs.Next()
		if err != nil {
			return nil, err
		}
		header := new(types.Header)
		if err := rlp.DecodeBytes(v, header); err != nil {
			return nil, fmt.Errorf("invalid block header RLP: hash=%x, number=%d, err=%w", k[8:], number, err)
		}
		res = append(res, header)
	}
	return res, nil
}

// WriteHeader stores a block header into the database and also stores the hash-
// to-number mapping.
func WriteHeader(db kv.RwTx, header *types.Header) error {
	var (
		hash      = header.Hash()
		number    = header.Number.Uint64()
		headerKey = dbutils.HeaderKey(number, hash)
	)

	if err := WriteHeaderNumber(db, hash, number); err != nil {
		return fmt.Errorf("HeaderNumber mapping: %w", err)
	}

	// Write the encoded header
	data, err := rlp.EncodeToBytes(header)
	if err != nil {
		return fmt.Errorf("WriteHeader: %w", err)
	}
	if err := db.Put(kv.Headers, headerKey, data); err != nil {
		return fmt.Errorf("WriteHeader: %w", err)
	}
	return nil
}

// DeleteHeader - dangerous, use PruneBlocks/TruncateBlocks methods
func DeleteHeader(db kv.Putter, hash common.Hash, number uint64) {
	if err := db.Delete(kv.Headers, dbutils.HeaderKey(number, hash)); err != nil {
		log.Crit("Failed to delete header", "err", err)
	}
	if err := db.Delete(kv.HeaderNumber, hash[:]); err != nil {
		log.Crit("Failed to delete hash to number mapping", "err", err)
	}
}

// Deprecated: use readBodyForStorage
func ReadStorageBodyRLP(db kv.Getter, hash common.Hash, number uint64) rlp.RawValue {
	bodyRlp, err := db.GetOne(kv.BlockBody, dbutils.BlockBodyKey(number, hash))
	if err != nil {
		log.Error("ReadStorageBodyRLP failed", "err", err)
	}
	return bodyRlp
}

// TxnRlpByIdxInBlock returns the stored encoding of the i-th transaction of a block, or nil when it does not exist.
func TxnRlpByIdxInBlock(db kv.Getter, blockHash common.Hash, blockNum uint64, txIdxInBlock int) ([]byte, error) {
	b, ok, err := ReadBodyOnlyTxnByKey(db, dbutils.BlockBodyKey(blockNum, blockHash))
	// TxCount includes the two system txns; txn ids are global, so an unchecked index reads another block
	if err != nil || !ok || txIdxInBlock < 0 || txIdxInBlock >= int(b.TxCount)-2 {
		return nil, err
	}
	v, err := db.GetOne(kv.EthTx, b.BaseUnsafeTxNum.At(txIdxInBlock).Bytes())
	if err != nil || len(v) == 0 {
		return nil, err
	}
	return v, nil
}

func CanonicalTransactions(db kv.Getter, from types.UnsafeTxNum, amount uint32) ([]types.Transaction, error) {
	return canonicalTransactions(db, from, amount, false)
}

// ErrTxnRangeDisplaced reports that kv.EthTx does not hold the numbers the
// caller asked for. The walk is positioned by a seek, so without this an
// absent range reads as the next block's transactions.
var ErrTxnRangeDisplaced = errors.New("kv.EthTx range displaced")

// ForEachStoredTxn walks amount rows of kv.EthTx from an unsafe txNum in order, calling
// fn with each row's place in the range and its stored encoding.
//
// It refuses a range the table does not hold whole at those keys. The walk
// underneath is positioned by a seek and stops at the count asked for, so a
// body whose rows are gone would otherwise be served whichever rows survive
// above the hole - a full count of another block's transactions, which nothing
// downstream can tell from the real ones.
func ForEachStoredTxn(db kv.Getter, from types.UnsafeTxNum, amount uint32, fn func(i uint32, stored []byte) error) error {
	i := uint32(0)
	if err := db.ForAmount(kv.EthTx, from.Bytes(), amount, func(k, v []byte) error {
		if want := from + types.UnsafeTxNum(i); len(k) < 8 || binary.BigEndian.Uint64(k) != want.U64() {
			return fmt.Errorf("%w: asked for %d, got %x", ErrTxnRangeDisplaced, want, k)
		}
		if err := fn(i, v); err != nil {
			return err
		}
		i++
		return nil
	}); err != nil {
		return err
	}
	if i != amount {
		return fmt.Errorf("%w: asked for %d rows from %d, got %d", ErrTxnRangeDisplaced, amount, from, i)
	}
	return nil
}

func canonicalTransactions(db kv.Getter, from types.UnsafeTxNum, amount uint32, txnHashes bool) ([]types.Transaction, error) {
	if amount == 0 {
		return []types.Transaction{}, nil
	}
	txs := make([]types.Transaction, amount)
	var encodings *types.TxnEncodings
	if txnHashes {
		encodings = types.NewTxnEncodings(int(amount))
		defer encodings.Release()
	}
	if err := ForEachStoredTxn(db, from, amount, func(i uint32, v []byte) error {
		var err error
		if txs[i], err = types.UnmarshalTransactionFromBinary(v, false /* blobTxnsAreWrappedWithBlobs */); err != nil {
			return err
		}
		if txnHashes {
			if err := encodings.Add(v, txs[i]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if txnHashes {
		encodings.CacheHashes(txs)
	}
	return txs, nil
}

// Write transactions into DB from baseUnsafeTxNum onwards
func WriteTransactions(rwTx kv.RwTx, txs []types.Transaction, baseUnsafeTxNum types.UnsafeTxNum) error {
	rawTxs := make([][]byte, len(txs))
	for i, txn := range txs {
		raw, err := rlp.EncodeToBytes(txn)
		if err != nil {
			return fmt.Errorf("broken txn rlp: %w", err)
		}
		rawTxs[i] = raw
	}
	return WriteRawTransactions(rwTx, rawTxs, baseUnsafeTxNum)
}

// Write already encoded transactions into DB from baseUnsafeTxNum onwards
func WriteRawTransactions(rwTx kv.RwTx, txs [][]byte, baseUnsafeTxNum types.UnsafeTxNum) error {
	txIdKey := make([]byte, 8)
	for txi, txn := range txs {
		binary.BigEndian.PutUint64(txIdKey, baseUnsafeTxNum.At(txi).U64())
		if err := rwTx.Append(kv.EthTx, txIdKey, txn); err != nil {
			return fmt.Errorf("baseUnsafeTxNum=%d: %w", baseUnsafeTxNum, err)
		}
	}
	return nil
}

// WriteBodyForStorage stores an RLP encoded block body into the database.
func WriteBodyForStorage(db kv.Putter, hash common.Hash, number uint64, body *types.BodyForStorage) error {
	data, err := rlp.EncodeToBytes(body)
	if err != nil {
		return err
	}
	return db.Put(kv.BlockBody, dbutils.BlockBodyKey(number, hash), data)
}

func ReadBodyWithTransactions(db kv.Getter, hash common.Hash, number uint64) (*types.Body, error) {
	return readBodyWithTransactions(db, hash, number, false)
}

func readBodyWithTransactions(db kv.Getter, hash common.Hash, number uint64, txnHashes bool) (*types.Body, error) {
	body, firstTxId, txCount := ReadBody(db, hash, number)
	if body == nil {
		return nil, nil
	}
	var err error
	body.Transactions, err = canonicalTransactions(db, firstTxId, txCount, txnHashes)
	if err != nil {
		return nil, err
	}
	return body, nil
}

// ReadRawBody is ReadBodyWithTransactions without decoding the transactions: each is returned in
// its binary (canonical EIP-2718) encoding, copied out of the database.
func ReadRawBody(db kv.Getter, hash common.Hash, number uint64) (*types.RawBody, error) {
	body, firstTxId, txCount := ReadBody(db, hash, number)
	if body == nil {
		return nil, nil
	}
	txs := make([][]byte, 0, txCount)
	if err := ForEachStoredTxn(db, firstTxId, txCount, func(_ uint32, v []byte) error {
		txn, err := types.BinaryFromStoredTxn(v)
		if err != nil {
			return err
		}
		txs = append(txs, bytes.Clone(txn))
		return nil
	}); err != nil {
		return nil, err
	}
	return &types.RawBody{Transactions: txs, Uncles: body.Uncles, Withdrawals: body.Withdrawals}, nil
}

func RawTransactionsRange(db kv.Getter, from, to uint64) (res [][]byte, err error) {
	blockKey := make([]byte, dbutils.NumberLength+length.Hash)
	encNum := make([]byte, 8)
	for i := from; i < to+1; i++ {
		binary.BigEndian.PutUint64(encNum, i)
		hash, err := db.GetOne(kv.HeaderCanonical, encNum)
		if err != nil {
			return nil, err
		}
		if len(hash) == 0 {
			continue
		}

		binary.BigEndian.PutUint64(blockKey, i)
		copy(blockKey[dbutils.NumberLength:], hash)
		bodyRlp, err := db.GetOne(kv.BlockBody, blockKey)
		if err != nil {
			return nil, err
		}
		if len(bodyRlp) == 0 {
			continue
		}
		baseUnsafeTxNum, txCount, err := types.DecodeOnlyTxMetadataFromBody(bodyRlp)
		if err != nil {
			return nil, err
		}
		if txCount <= 2 {
			continue
		}

		// TxCount counts the two system txns, which have no kv.EthTx entries;
		// reading from the system slot drifts into neighbouring blocks' txns.
		if err := ForEachStoredTxn(db, baseUnsafeTxNum.First(), txCount-2, func(_ uint32, v []byte) error {
			res = append(res, v)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return
}

func ReadBodyOnlyTxnByKey(db kv.Getter, k []byte) (b types.BodyOnlyTxn, ok bool, err error) {
	bodyRlp, err := db.GetOne(kv.BlockBody, k)
	if err != nil || len(bodyRlp) == 0 {
		return b, false, err
	}
	err = b.DecodeRLPBytes(bodyRlp)
	return b, err == nil, err
}

func ReadBodyForStorageByKey(db kv.Getter, k []byte) (*types.BodyForStorage, error) {
	bodyRlp, err := db.GetOne(kv.BlockBody, k)
	if err != nil {
		return nil, err
	}
	if len(bodyRlp) == 0 {
		return nil, nil
	}
	bodyForStorage := new(types.BodyForStorage)
	if err := rlp.DecodeBytes(bodyRlp, bodyForStorage); err != nil {
		return nil, err
	}

	return bodyForStorage, nil
}

func ReadBody(db kv.Getter, hash common.Hash, number uint64) (*types.Body, types.UnsafeTxNum, uint32) {
	data := ReadStorageBodyRLP(db, hash, number)
	if len(data) == 0 {
		return nil, 0, 0
	}
	bodyForStorage := new(types.BodyForStorage)
	err := rlp.DecodeBytes(data, bodyForStorage)
	if err != nil {
		log.Error("Invalid block body RLP", "hash", hash, "err", err)
		return nil, 0, 0
	}
	body := new(types.Body)
	body.Uncles = bodyForStorage.Uncles
	body.Withdrawals = bodyForStorage.Withdrawals

	if bodyForStorage.TxCount < 2 {
		panic(fmt.Sprintf("block body hash too few txs amount: %d, %d", number, bodyForStorage.TxCount))
	}
	return body, bodyForStorage.BaseUnsafeTxNum.First(), bodyForStorage.TxCount - 2 // 1 system txn in the beginning of block, and 1 at the end
}

// ReadBlockAccessListBytes reads the RLP-encoded block access list sidecar for a block.
func ReadBlockAccessListBytes(db kv.Getter, hash common.Hash, number uint64) ([]byte, error) {
	data, err := db.GetOne(kv.BlockAccessList, dbutils.BlockBodyKey(number, hash))
	if err != nil {
		return nil, err
	}
	return data, nil
}

// ReadBlockAccessList reads and decodes the block access list sidecar.
func ReadBlockAccessList(db kv.Getter, hash common.Hash, number uint64) (types.BlockAccessList, error) {
	data, err := ReadBlockAccessListBytes(db, hash, number)
	if err != nil || len(data) == 0 {
		return nil, err
	}
	return types.DecodeBlockAccessListBytes(data)
}

// WriteBlockAccessListBytes stores the RLP-encoded block access list sidecar for
// a block. This is secondary storage (serving, backfill, unwind); the primary
// carry into execution is Block.BlockAccessList(), written via the block overlay
// in InsertBlocks and flushed at commit.
func WriteBlockAccessListBytes(db kv.Putter, hash common.Hash, number uint64, data []byte) error {
	if err := db.Put(kv.BlockAccessList, dbutils.BlockBodyKey(number, hash), data); err != nil {
		return fmt.Errorf("failed to store block access list: %w", err)
	}
	return nil
}

func HasSenders(db kv.Getter, hash common.Hash, number uint64) (bool, error) {
	return db.Has(kv.Senders, dbutils.BlockBodyKey(number, hash))
}

func ReadSenders(db kv.Getter, hash common.Hash, number uint64) ([]common.Address, error) {
	data, err := db.GetOne(kv.Senders, dbutils.BlockBodyKey(number, hash))
	if err != nil {
		return nil, fmt.Errorf("readSenders failed: %w", err)
	}
	senders := make([]common.Address, len(data)/length.Addr)
	for i := range senders {
		copy(senders[i][:], data[i*length.Addr:])
	}
	return senders, nil
}

func WriteRawBodyIfNotExists(db kv.RwTx, hash common.Hash, number uint64, body *types.RawBody) (ok bool, err error) {
	exists, err := db.Has(kv.BlockBody, dbutils.BlockBodyKey(number, hash))
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}
	return WriteRawBody(db, hash, number, body)
}

func WriteRawBody(db kv.RwTx, hash common.Hash, number uint64, body *types.RawBody) (ok bool, err error) {
	baseUnsafeTxNum, err := db.IncrementSequence(kv.EthTx, uint64(types.TxCountToTxAmount(len(body.Transactions))))
	if err != nil {
		return false, err
	}
	data := types.BodyForStorage{
		BaseUnsafeTxNum: types.UnsafeTxNum(baseUnsafeTxNum),
		TxCount:         types.TxCountToTxAmount(len(body.Transactions)), /*system txs*/
		Uncles:          body.Uncles,
		Withdrawals:     body.Withdrawals,
	}
	// The transactions go in before the body record. A body names the rows it
	// owns, so a reader that sees the body without them is served a block short
	// of its transactions - and the insertion overlay is read while it is being
	// written, where the order of the two writes is observable.
	if err = WriteRawTransactions(db, body.Transactions, data.BaseUnsafeTxNum); err != nil {
		return false, fmt.Errorf("WriteRawTransactions: %w", err)
	}
	if err = WriteBodyForStorage(db, hash, number, &data); err != nil {
		return false, fmt.Errorf("WriteBodyForStorage: %w", err)
	}
	return true, nil
}

func WriteBody(db kv.RwTx, hash common.Hash, number uint64, body *types.Body) (err error) {
	baseUnsafeTxNum, err := db.IncrementSequence(kv.EthTx, uint64(types.TxCountToTxAmount(len(body.Transactions))))
	if err != nil {
		return err
	}
	data := types.BodyForStorage{
		BaseUnsafeTxNum: types.UnsafeTxNum(baseUnsafeTxNum),
		TxCount:         types.TxCountToTxAmount(len(body.Transactions)),
		Uncles:          body.Uncles,
		Withdrawals:     body.Withdrawals,
	}
	// See WriteRawBody: the rows go in before the body that names them.
	if err = WriteTransactions(db, body.Transactions, data.BaseUnsafeTxNum); err != nil {
		return fmt.Errorf("failed to WriteTransactions: %w", err)
	}
	if err = WriteBodyForStorage(db, hash, number, &data); err != nil {
		return fmt.Errorf("failed to write body: %w", err)
	}
	return nil
}

func WriteSenders(db kv.Putter, hash common.Hash, number uint64, senders []common.Address) error {
	data := make([]byte, length.Addr*len(senders))
	for i, sender := range senders {
		copy(data[i*length.Addr:], sender[:])
	}
	if err := db.Put(kv.Senders, dbutils.BlockBodyKey(number, hash), data); err != nil {
		return fmt.Errorf("failed to store block senders: %w", err)
	}
	return nil
}

// DeleteBody removes all block body data associated with a hash.
func DeleteBody(db kv.Putter, hash common.Hash, number uint64) {
	if err := db.Delete(kv.BlockBody, dbutils.BlockBodyKey(number, hash)); err != nil {
		log.Crit("Failed to delete block body", "err", err)
	}
	if err := db.Delete(kv.BlockAccessList, dbutils.BlockBodyKey(number, hash)); err != nil {
		log.Crit("Failed to delete block access list", "err", err)
	}
}

// DeleteBadBlock removes the header, total difficulty, hash-to-number entry, body, transactions,
// senders and access list of a block that failed validation.
func DeleteBadBlock(db kv.RwTx, hash common.Hash, number uint64) error {
	key := dbutils.BlockBodyKey(number, hash)
	b, ok, err := ReadBodyOnlyTxnByKey(db, key)
	if err != nil {
		return err
	}
	if ok {
		if err := deleteTxs(db, b); err != nil {
			return err
		}
	}
	for _, table := range []string{kv.Senders, kv.BlockBody, kv.BlockAccessList, kv.Headers, kv.HeaderTD} {
		if err := db.Delete(table, key); err != nil {
			return err
		}
	}
	return db.Delete(kv.HeaderNumber, hash[:])
}

func deleteTxs(db kv.RwTx, b types.BodyOnlyTxn) error {
	txIDBytes := make([]byte, 8)
	for id := b.BaseUnsafeTxNum; id <= b.BaseUnsafeTxNum.LastSystemTx(b.TxCount); id++ {
		binary.BigEndian.PutUint64(txIDBytes, id.U64())
		if err := db.Delete(kv.EthTx, txIDBytes); err != nil {
			return err
		}
	}
	return nil
}

// CanonicalBodyReader resolves a canonical block's stored body. The db copy is
// dropped once the block is retired, so callers that must cross the retirement
// horizon pass a reader that falls through to the block segments.
type CanonicalBodyReader func(blockNum uint64, hash common.Hash) (*types.BodyForStorage, error)

// AppendCanonicalTxNumsFromTip appends canonical txNums starting at from,
// retrying from the index tip when from sits above it.
//
// Canonical markers run ahead of the txNums index: insertion writes a
// marker for every block but appends txNums only when the marker
// changed. A caller holding a canonical block number therefore cannot
// assume it is the tip, and AppendCanonicalTxNums refuses to leave a
// hole. Callers that derive from from the canonical chain want this
// wrapper; callers that have just truncated to from-1 can append
// directly.
func AppendCanonicalTxNumsFromTip(tx kv.RwTx, from uint64, body CanonicalBodyReader) error {
	beforeBlock, beforeTxNum, err := rawdbv3.TxNums.Last(tx)
	if err != nil {
		return err
	}

	appendErr := AppendCanonicalTxNums(tx, from, body)
	if gap, ok := errors.AsType[rawdbv3.ErrTxNumsAppendWithGap](appendErr); ok {
		appendErr = AppendCanonicalTxNums(tx, gap.LastBlock()+1, body)
	}
	if appendErr != nil {
		return appendErr
	}

	afterBlock, afterTxNum, err := rawdbv3.TxNums.Last(tx)
	if err != nil {
		return err
	}
	// Genesis keeps blockNum 0, so an empty index and an index holding only
	// genesis both report block 0 — progress has to be judged on txNum too.
	if afterBlock > beforeBlock || afterTxNum > beforeTxNum {
		return nil
	}
	// The append reads canonical hashes and bodies from the db alone, so it
	// stops at the first block already retired into the segments — under
	// minimal pruning a canonical marker whose body is gone. Reporting that
	// as success pins txNums below the head for good: execution then finds
	// no work and the head never moves again.
	for _, blockNum := range []uint64{afterBlock + 1, from} {
		h, err := ReadCanonicalHash(tx, blockNum)
		if err != nil {
			return err
		}
		if h != (common.Hash{}) {
			return fmt.Errorf("txNums stuck at %d: block %d is canonical but the append could not reach it", afterBlock, blockNum)
		}
	}
	return nil
}

// canonicalBodyForStorage reads a block's stored body, falling back to the
// caller's reader once the db copy has been pruned away by retirement. Both
// paths yield the stored TxCount, which counts the two system txns — the
// block reader's Body() subtracts them, so it cannot be used here.
func canonicalBodyForStorage(tx kv.Getter, hash common.Hash, blockNum uint64, body CanonicalBodyReader) (*types.BodyForStorage, error) {
	if data := ReadStorageBodyRLP(tx, hash, blockNum); len(data) > 0 {
		bodyForStorage := &types.BodyForStorage{}
		if err := rlp.DecodeBytes(data, bodyForStorage); err != nil {
			return nil, err
		}
		return bodyForStorage, nil
	}
	if body == nil {
		return nil, nil
	}
	return body(blockNum, hash)
}

func AppendCanonicalTxNums(tx kv.RwTx, from uint64, body CanonicalBodyReader) (err error) {
	nextBaseTxNum := 0
	if from > 0 {
		nextBaseTxNumFromDb, err := rawdbv3.TxNums.Max(context.Background(), tx, from-1)
		if err != nil {
			return err
		}
		nextBaseTxNum = int(nextBaseTxNumFromDb)
		nextBaseTxNum++
	}
	for blockNum := from; ; blockNum++ {
		h, err := ReadCanonicalHash(tx, blockNum)
		if err != nil {
			return err
		}
		if h == (common.Hash{}) {
			break
		}

		bodyForStorage, err := canonicalBodyForStorage(tx, h, blockNum, body)
		if err != nil {
			return err
		}
		if bodyForStorage == nil {
			break
		}

		nextBaseTxNum += int(bodyForStorage.TxCount)
		err = rawdbv3.TxNums.Append(tx, blockNum, uint64(nextBaseTxNum-1))
		if err != nil {
			return err
		}
	}
	return nil
}

// ReadTd retrieves a block's total difficulty corresponding to the hash.
func ReadTd(db kv.Getter, hash common.Hash, number uint64) (*uint256.Int, error) {
	data, err := db.GetOne(kv.HeaderTD, dbutils.HeaderKey(number, hash))
	if err != nil {
		return nil, fmt.Errorf("failed ReadTd: %w", err)
	}
	if len(data) == 0 {
		return nil, nil
	}
	td := new(uint256.Int)
	if err := rlp.DecodeBytes(data, td); err != nil {
		return nil, fmt.Errorf("invalid block total difficulty RLP: %x, %w", hash, err)
	}
	return td, nil
}

func ReadTdByHash(db kv.Getter, hash common.Hash) (*uint256.Int, error) {
	headNumber := ReadHeaderNumber(db, hash)
	if headNumber == nil {
		return nil, nil
	}
	return ReadTd(db, hash, *headNumber)
}

// WriteTd stores the total difficulty of a block into the database.
func WriteTd(db kv.Putter, hash common.Hash, number uint64, td uint256.Int) error {
	data, err := rlp.EncodeToBytes(&td)
	if err != nil {
		return fmt.Errorf("failed to RLP encode block total difficulty: %w", err)
	}
	if err := db.Put(kv.HeaderTD, dbutils.HeaderKey(number, hash), data); err != nil {
		return fmt.Errorf("failed to store block total difficulty: %w", err)
	}
	return nil
}

// TruncateTd removes all block total difficulty from block number N
func TruncateTd(tx kv.RwTx, blockFrom uint64) error {
	if err := tx.ForEach(kv.HeaderTD, hexutil.EncodeTs(blockFrom), func(k, _ []byte) error {
		return tx.Delete(kv.HeaderTD, k)
	}); err != nil {
		return fmt.Errorf("TruncateTd: %w", err)
	}
	return nil
}

func readBlock(tx kv.Getter, hash common.Hash, number uint64, txnHashes bool) (*types.Block, error) {
	header := ReadHeader(tx, hash, number)
	if header == nil {
		return nil, nil
	}
	// A body that cannot be read is not a body that is not there: reporting the
	// block absent would let a caller treat a fault as a block it may supply
	// again.
	body, err := readBodyWithTransactions(tx, hash, number, txnHashes)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return nil, nil
	}
	return types.NewBlockFromStorage(hash, header, body.Transactions, body.Uncles, body.Withdrawals, nil), nil
}

// ReadBlock retrieves an entire block corresponding to the hash, assembling it
// back from the stored header and body. It returns nil when either part is not
// there, and an error when one is there but cannot be read.
func ReadBlock(tx kv.Getter, hash common.Hash, number uint64) (*types.Block, error) {
	return readBlock(tx, hash, number, false)
}

// HasBlock - is more efficient than ReadBlock because doesn't read transactions.
// It's is not equivalent of HasHeader because headers and bodies written by different stages
func HasBlock(db kv.Getter, hash common.Hash, number uint64) bool {
	body := ReadStorageBodyRLP(db, hash, number)
	return len(body) > 0
}

// ReadBlockWithSenders reads a block and its senders. Set txnHashes to precompute the
// transaction IDs for callers that read them all.
func ReadBlockWithSenders(db kv.Getter, hash common.Hash, number uint64, txnHashes bool) (*types.Block, []common.Address, error) {
	block, err := readBlock(db, hash, number, txnHashes)
	if err != nil {
		return nil, nil, err
	}
	if block == nil {
		return nil, nil, nil
	}
	senders, err := ReadSenders(db, hash, number)
	if err != nil {
		return nil, nil, err
	}
	if len(senders) != block.Transactions().Len() {
		return block, senders, nil // no senders is fine - will recover them on the fly
	}
	block.SendersToTxs(senders)
	return block, senders, nil
}

// WriteBlock serializes a block into the database, header and body separately.
func WriteBlock(db kv.RwTx, block *types.Block) error {
	if err := WriteHeader(db, block.HeaderNoCopy()); err != nil {
		return err
	}
	if err := WriteBody(db, block.Hash(), block.NumberU64(), block.Body()); err != nil {
		return err
	}
	return nil
}

// PruneBlocks - delete [1, to) old blocks after moving it to snapshots.
// keeps genesis in db: [1, to)
// doesn't change sequences of kv.EthTx
// doesn't delete Receipts, Senders, Canonical markers, TotalDifficulty
// Returns false if there is nothing to prune
func PruneBlocks(tx kv.RwTx, blockTo uint64, blocksDeleteLimit int) (deleted int, err error) {
	c, err := tx.Cursor(kv.Headers)
	if err != nil {
		return deleted, err
	}
	defer c.Close()

	// find first non-genesis block
	firstK, _, err := c.Seek(hexutil.EncodeTs(1))
	if err != nil {
		return deleted, err
	}
	if firstK == nil { // nothing to delete
		return deleted, err
	}
	blockFrom := binary.BigEndian.Uint64(firstK)
	stopAtBlock := min(blockTo, blockFrom+uint64(blocksDeleteLimit))

	var b types.BodyOnlyTxn
	var ok bool

	for k, _, err := c.Current(); k != nil; k, _, err = c.Next() {
		if err != nil {
			return deleted, err
		}

		n := binary.BigEndian.Uint64(k)
		if n >= stopAtBlock { // [from, to)
			break
		}

		b, ok, err = ReadBodyOnlyTxnByKey(tx, k)
		if err != nil {
			return deleted, err
		}
		if !ok {
			log.Debug("PruneBlocks: block body not found", "height", n)
		} else if err := deleteTxs(tx, b); err != nil {
			return deleted, err
		}
		// Copying k because otherwise the same memory will be reused
		// for the next key and Delete below will end up deleting 1 more record than required
		kCopy := bytes.Clone(k)
		if err := tx.Delete(kv.Senders, kCopy); err != nil {
			return deleted, err
		}
		if err := tx.Delete(kv.BlockBody, kCopy); err != nil {
			return deleted, err
		}
		if err := tx.Delete(kv.BlockAccessList, kCopy); err != nil {
			return deleted, err
		}
		if err := tx.Delete(kv.Headers, kCopy); err != nil {
			return deleted, err
		}

		deleted++
	}

	return deleted, nil
}

func TruncateCanonicalChain(db kv.RwTx, from uint64) error {
	return db.ForEach(kv.HeaderCanonical, hexutil.EncodeTs(from), func(k, _ []byte) error {
		return db.Delete(kv.HeaderCanonical, k)
	})
}

// TruncateBlocks - delete block >= blockFrom
// does NOT change sequences of kv.EthTx - whoever removes the blocks owns the
// anchor, because only they know where the surviving chain ends
// doesn't delete Receipts, Senders, Canonical markers, TotalDifficulty
// FirstFreeUnsafeTxNum returns the first number no body in the db holds: one
// past the top of the highest span any of them carries. It is the only bound on
// kv.EthTx that holds whatever the canonical chain now counts, since a span
// follows the order its body was written and not its height.
func FirstFreeUnsafeTxNum(ctx context.Context, tx kv.Tx) (types.UnsafeTxNum, error) {
	var free types.UnsafeTxNum
	err := tx.ForEach(kv.BlockBody, nil, func(_, v []byte) error {
		var b types.BodyOnlyTxn
		if err := b.DecodeRLPBytes(v); err != nil {
			return err
		}
		if end := b.BaseUnsafeTxNum.LastSystemTx(b.TxCount) + 1; end > free {
			free = end
		}
		return ctx.Err()
	})
	return free, err
}

// TruncateEthTxToSurvivingBodies removes every kv.EthTx row above the spans the
// remaining bodies hold and puts the table's sequence on the first identifier
// none of them uses. Call it once the blocks above the new head are gone.
//
// The bound is the highest span any surviving body holds rather than the one
// the new head holds. A body's span follows the order it was written and not
// its height, so a body at or below the head - one that lost a race for its
// height, or one whose own header has since gone - can own identifiers above
// the head's. Bounding by the head would drop that body's rows and then hand
// the same identifiers to the next block written.
func TruncateEthTxToSurvivingBodies(ctx context.Context, tx kv.RwTx) error {
	free, err := FirstFreeUnsafeTxNum(ctx, tx)
	if err != nil {
		return err
	}

	c, err := tx.RwCursor(kv.EthTx)
	if err != nil {
		return err
	}
	defer c.Close()

	seekKey := make([]byte, 8)
	binary.BigEndian.PutUint64(seekKey, free.U64())
	for k, _, err := c.Seek(seekKey); k != nil; k, _, err = c.Next() {
		if err != nil {
			return err
		}
		if len(k) < 8 || binary.BigEndian.Uint64(k) < free.U64() {
			continue
		}
		if err := c.DeleteCurrent(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return tx.ResetSequence(kv.EthTx, free.U64())
}

func TruncateBlocks(ctx context.Context, tx kv.RwTx, blockFrom uint64) error {
	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()
	if blockFrom < 1 { // protect genesis
		blockFrom = 1
	}
	return tx.ForEach(kv.Headers, hexutil.EncodeTs(blockFrom), func(k, v []byte) error {
		b, ok, err := ReadBodyOnlyTxnByKey(tx, k)
		if err != nil {
			return err
		}
		if ok {
			if err := deleteTxs(tx, b); err != nil {
				return err
			}
		}
		// Copying k because otherwise the same memory will be reused
		// for the next key and Delete below will end up deleting 1 more record than required
		kCopy := bytes.Clone(k)
		if err := tx.Delete(kv.Senders, kCopy); err != nil {
			return err
		}
		if err := tx.Delete(kv.BlockBody, kCopy); err != nil {
			return err
		}
		if err := tx.Delete(kv.BlockAccessList, kCopy); err != nil {
			return err
		}
		if err := tx.Delete(kv.Headers, kCopy); err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-logEvery.C:
			log.Info("TruncateBlocks", "block", binary.BigEndian.Uint64(kCopy))
		default:
		}
		return nil
	})
}

func ReadHeaderByNumber(db kv.Getter, number uint64) *types.Header {
	hash, err := ReadCanonicalHash(db, number)
	if err != nil {
		log.Error("ReadCanonicalHash failed", "err", err)
		return nil
	}
	if hash == (common.Hash{}) {
		return nil
	}

	return ReadHeader(db, hash, number)
}

func ReadFirstNonGenesisHeaderNumber(tx kv.Tx) (uint64, bool, error) {
	v, err := rawdbv3.SecondKey(tx, kv.Headers)
	if err != nil {
		return 0, false, err
	}
	if len(v) == 0 {
		return 0, false, nil
	}
	return binary.BigEndian.Uint64(v), true, nil
}

func ReadHeaderByHash(db kv.Getter, hash common.Hash) (*types.Header, error) {
	number := ReadHeaderNumber(db, hash)
	if number == nil {
		return nil, nil
	}
	return ReadHeader(db, hash, *number), nil
}

// DeleteNewerEpochs drops [blockNum, ∞)
func DeleteNewerEpochs(tx kv.RwTx, number uint64) error {
	if err := tx.ForEach(kv.PendingEpoch, hexutil.EncodeTs(number), func(k, v []byte) error {
		return tx.Delete(kv.PendingEpoch, k)
	}); err != nil {
		return err
	}
	return tx.ForEach(kv.Epoch, hexutil.EncodeTs(number), func(k, v []byte) error {
		return tx.Delete(kv.Epoch, k)
	})
}

func ReadEpoch(tx kv.Tx, blockNum uint64, blockHash common.Hash) (transitionProof []byte, err error) {
	k := make([]byte, dbutils.NumberLength+length.Hash)
	binary.BigEndian.PutUint64(k, blockNum)
	copy(k[dbutils.NumberLength:], blockHash[:])
	return tx.GetOne(kv.Epoch, k)
}

func FindEpochBeforeOrEqualNumber(tx kv.Tx, n uint64) (blockNum uint64, blockHash common.Hash, transitionProof []byte, err error) {
	c, err := tx.Cursor(kv.Epoch)
	if err != nil {
		return 0, common.Hash{}, nil, err
	}
	defer c.Close()
	seek := hexutil.EncodeTs(n)
	k, v, err := c.Seek(seek)
	if err != nil {
		return 0, common.Hash{}, nil, err
	}
	if k != nil {
		num := binary.BigEndian.Uint64(k)
		if num == n {
			return n, common.BytesToHash(k[dbutils.NumberLength:]), v, nil
		}
	}
	k, v, err = c.Prev()
	if err != nil {
		return 0, common.Hash{}, nil, err
	}
	if k == nil {
		return 0, common.Hash{}, nil, nil
	}
	return binary.BigEndian.Uint64(k), common.BytesToHash(k[dbutils.NumberLength:]), v, nil
}

func WriteEpoch(tx kv.RwTx, blockNum uint64, blockHash common.Hash, transitionProof []byte) (err error) {
	k := make([]byte, dbutils.NumberLength+length.Hash)
	binary.BigEndian.PutUint64(k, blockNum)
	copy(k[dbutils.NumberLength:], blockHash[:])
	return tx.Put(kv.Epoch, k, transitionProof)
}

func ReadPendingEpoch(tx kv.Tx, blockNum uint64, blockHash common.Hash) (transitionProof []byte, err error) {
	k := make([]byte, 8+32)
	binary.BigEndian.PutUint64(k, blockNum)
	copy(k[8:], blockHash[:])
	return tx.GetOne(kv.PendingEpoch, k)
}

func WritePendingEpoch(tx kv.RwTx, blockNum uint64, blockHash common.Hash, transitionProof []byte) (err error) {
	k := make([]byte, 8+32)
	binary.BigEndian.PutUint64(k, blockNum)
	copy(k[8:], blockHash[:])
	return tx.Put(kv.PendingEpoch, k, transitionProof)
}

// PruneTable has `limit` parameter to avoid too large data deletes per one sync cycle - better delete by small portions to reduce db.FreeList size
func PruneTable(tx kv.RwTx, table string, pruneTo uint64, ctx context.Context, limit int, timeout time.Duration, logger log.Logger, logPrefix string) error {
	t := time.Now()
	c, err := tx.RwCursor(table)
	if err != nil {
		return fmt.Errorf("failed to create cursor for pruning %w", err)
	}
	defer c.Close()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()

	i := 0
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		if err != nil {
			return err
		}
		i++
		if i > limit {
			break
		}

		blockNum := binary.BigEndian.Uint64(k)
		if blockNum >= pruneTo {
			break
		}

		if err = c.DeleteCurrent(); err != nil {
			return fmt.Errorf("failed to remove for block %d: %w", blockNum, err)
		}
		if i%1000 == 0 {
			select {
			case <-ctx.Done():
				return common.ErrStopped
			case <-logEvery.C:
				logger.Info(fmt.Sprintf("[%s] pruning table periodic progress", logPrefix), "table", table, "blockNum", blockNum)
			default:
			}
			if time.Since(t) > timeout {
				break
			}
		}
	}
	return nil
}

func WriteDBSchemaVersion(tx kv.RwTx) error {
	var version [12]byte
	binary.BigEndian.PutUint32(version[:], kv.DBSchemaVersion.Major)
	binary.BigEndian.PutUint32(version[4:], kv.DBSchemaVersion.Minor)
	binary.BigEndian.PutUint32(version[8:], kv.DBSchemaVersion.Patch)
	if err := tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, version[:]); err != nil {
		return fmt.Errorf("writing DB schema version: %w", err)
	}
	return nil
}

func ReadDBSchemaVersion(tx kv.Tx) (major, minor, patch uint32, ok bool, err error) {
	existingVersion, err := tx.GetOne(kv.DatabaseInfo, kv.DBSchemaVersionKey)
	if err != nil {
		return 0, 0, 0, false, fmt.Errorf("reading DB schema version: %w", err)
	}
	if len(existingVersion) == 0 {
		return 0, 0, 0, false, nil
	}
	if len(existingVersion) != 12 {
		return 0, 0, 0, false, fmt.Errorf("incorrect length of DB schema version: %d", len(existingVersion))
	}

	major = binary.BigEndian.Uint32(existingVersion)
	minor = binary.BigEndian.Uint32(existingVersion[4:])
	patch = binary.BigEndian.Uint32(existingVersion[8:])
	return major, minor, patch, true, nil
}

func ReadDBCommitmentHistoryEnabled(tx kv.Tx) (bool, bool, error) {
	commitmentHistoryEnabled, err := tx.GetOne(kv.DatabaseInfo, kv.CommitmentLayoutFlagKey)
	if err != nil {
		return false, false, fmt.Errorf("reading DB commitment history enabled flag: %w", err)
	}
	if len(commitmentHistoryEnabled) == 0 {
		return false, false, nil
	}
	if len(commitmentHistoryEnabled) != 1 {
		return false, false, fmt.Errorf("incorrect length of DB commitment history enabled flag: %d", len(commitmentHistoryEnabled))
	}
	if bytes.Equal(commitmentHistoryEnabled, kv.CommitmentLayoutFlagEnabledVal) {
		return true, true, nil
	}
	if bytes.Equal(commitmentHistoryEnabled, kv.CommitmentLayoutFlagDisabledVal) {
		return false, true, nil
	}
	return false, false, fmt.Errorf("incorrect value of DB commitment history enabled flag: %x", commitmentHistoryEnabled)
}

func WriteDBCommitmentHistoryEnabled(tx kv.RwTx, enabled bool) error {
	var value []byte
	if enabled {
		value = kv.CommitmentLayoutFlagEnabledVal
	} else {
		value = kv.CommitmentLayoutFlagDisabledVal
	}
	if err := tx.Put(kv.DatabaseInfo, kv.CommitmentLayoutFlagKey, value); err != nil {
		return fmt.Errorf("writing DB commitment history enabled flag: %w", err)
	}
	return nil
}

func ReadCaplinBlobsArchiveFromSlot(tx kv.Getter) (uint64, error) {
	v, err := tx.GetOne(kv.DatabaseInfo, kv.CaplinBlobsArchiveFromSlotKey)
	if err != nil {
		return 0, fmt.Errorf("reading caplin blobs archive from-slot: %w", err)
	}
	if len(v) == 0 {
		return 0, nil
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("incorrect length of caplin blobs archive from-slot: %d", len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}

func RaiseCaplinBlobsArchiveFromSlot(tx kv.RwTx, slot uint64) error {
	stored, err := ReadCaplinBlobsArchiveFromSlot(tx)
	if err != nil {
		return err
	}
	if slot <= stored {
		return nil
	}
	if err := tx.Put(kv.DatabaseInfo, kv.CaplinBlobsArchiveFromSlotKey, binary.BigEndian.AppendUint64(nil, slot)); err != nil {
		return fmt.Errorf("writing caplin blobs archive from-slot: %w", err)
	}
	return nil
}

type RCacheV2Query struct {
	BlockNum  uint64
	BlockHash common.Hash
	TxnHash   common.Hash
	TxNum     uint64

	DontCalcBloom bool // avoid calculating bloom (can be bottleneck)
}

// doesn't do DeriveFieldsV4ForCachedReceipt
func ReceiptCacheV2Stream(tx kv.TemporalTx, fromTxNum, toTxNum uint64) (stream.Duo[uint64, *types.Receipt], error) {
	it, err := tx.Debug().TraceKey(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, fromTxNum, toTxNum)
	if err != nil {
		return nil, err
	}

	return stream.TransformDuoV(it, func(txNum uint64, v []byte) (uint64, *types.Receipt, error) {
		if len(v) == 0 {
			return txNum, nil, nil
		}

		//fmt.Println("stream", "txnum", txNum, "v", len(v))

		receipt := &types.ReceiptForStorage{}
		if err := rlp.DecodeBytes(v, receipt); err != nil {
			return txNum, nil, fmt.Errorf("%w, of txNum %d, len(v)=%d", err, txNum, len(v))
		}
		res := (*types.Receipt)(receipt)
		//res.DeriveFieldsV4ForCachedReceipt(query.BlockHash, query.BlockNum, query.TxnHash, !query.DontCalcBloom)
		return txNum, res, nil
	}), nil
}

// belowReceiptCache reports whether the retained receipt cache starts after txNum. Such a receipt is a miss, not an
// error: state history can reach further back than the cache, and the caller can re-execute the transaction.
func belowReceiptCache(tx kv.TemporalTx, txNum uint64) bool {
	debug := tx.Debug()
	if debug == nil {
		return false
	}
	start, err := debug.HistoryStartFrom(kv.RCacheDomain)
	return err == nil && txNum < start
}

func ReadReceiptCacheV2(tx kv.TemporalTx, query RCacheV2Query, txIndex int) (*types.Receipt, bool, error) {
	afterTx := query.TxNum + 1 // history stores the value before the change
	v, ok, err := tx.HistorySeek(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, afterTx)
	if err != nil {
		if belowReceiptCache(tx, afterTx) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	if len(v) == 0 {
		return nil, false, nil
	}

	// Convert the receipts from their storage form to their internal representation
	receipt := &types.ReceiptForStorage{}
	if err := rlp.DecodeBytes(v, receipt); err != nil {
		return nil, false, fmt.Errorf("%w, of block %d, len(v)=%d", err, query.BlockNum, len(v))
	}
	res := (*types.Receipt)(receipt)
	if int(res.TransactionIndex) != txIndex {
		// Some receipt cache files store the txNum instead of the position as the index of a step's first receipt,
		// and the other fields of such an entry are right. Any other index is not this transaction's receipt.
		if uint64(res.TransactionIndex) != query.TxNum {
			return nil, false, nil
		}
		warnTxNumAsReceiptIndex(query)
		res.TransactionIndex = uint(txIndex)
	}
	res.DeriveFieldsV4ForCachedReceipt(query.BlockHash, query.BlockNum, query.TxnHash, !query.DontCalcBloom)
	return res, true, nil
}

// txNumAsReceiptIndexSteps holds the steps already reported by warnTxNumAsReceiptIndex, so a range scan warns once
// per step.
var txNumAsReceiptIndexSteps sync.Map

// warnTxNumAsReceiptIndex reports, once per step, a cached receipt that stores its txNum as its index, so that the
// operator can regenerate the receipt cache files that cover it.
func warnTxNumAsReceiptIndex(query RCacheV2Query) {
	if _, reported := txNumAsReceiptIndexSteps.LoadOrStore(query.TxNum/config3.DefaultStepSize, struct{}{}); reported {
		return
	}
	log.Warn("[rcache] cached receipt stores its txNum as its index, regenerate the rcache files that cover it",
		"block", query.BlockNum, "txNum", query.TxNum)
}

func ReadReceiptsCacheV2(tx kv.TemporalTx, block *types.Block, txNumReader rawdbv3.TxNumsReader) (types.Receipts, error) {
	transactions := block.Transactions()
	// Hashing the transactions overlaps with reading the receipts.
	hashed := make(chan struct{})
	go func() {
		defer close(hashed)
		for _, txn := range transactions {
			txn.Hash()
		}
	}()
	defer func() { <-hashed }()

	res, err := ReadBlockReceiptsCacheV2(context.Background(), tx, block.NumberU64(), txNumReader)
	if err != nil {
		return nil, err
	}
	<-hashed
	return DeriveCachedBlockReceipts(block, res), nil
}

// DeriveCachedBlockReceipts completes the RCacheV2 receipts of block with the block fields.
// It returns nil when res does not hold one receipt per transaction: block receipt RPCs require the full set.
func DeriveCachedBlockReceipts(block *types.Block, res types.Receipts) types.Receipts {
	transactions := block.Transactions()
	if len(res) != len(transactions) {
		return nil
	}
	blockHash, blockNum := block.Hash(), block.NumberU64()
	for i, x := range res {
		x.DeriveFieldsV4ForCachedReceipt(blockHash, blockNum, transactions[i].Hash(), false)
	}
	return res
}

func WriteReceiptCacheV2(tx kv.TemporalPutDel, receipt *types.Receipt, txNum uint64) error {
	var w rawtemporaldb.ReceiptWriter
	return w.Append(tx, receipt, txNum)
}

// ReadBlockReceiptsCacheV2 reads and decodes the RCacheV2 receipts of blockNum without the block.
// Their Bloom stays unset: LogsBloom derives it on demand. A gap returns nil, and a missing tail returns a shorter list.
func ReadBlockReceiptsCacheV2(ctx context.Context, tx kv.TemporalTx, blockNum uint64, txNumReader rawdbv3.TxNumsReader) (res types.Receipts, err error) {
	minTxNum, err := txNumReader.Min(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	maxTxNum, err := txNumReader.Max(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}
	for txNum := minTxNum; txNum < maxTxNum+1; txNum++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, ok, err := tx.HistorySeek(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, txNum+1)
		if err != nil {
			if belowReceiptCache(tx, txNum+1) {
				return nil, nil
			}
			return nil, err
		}
		if !ok || len(v) == 0 {
			continue
		}
		receipt := &types.ReceiptForStorage{}
		if err := rlp.DecodeBytes(v, receipt); err != nil {
			return nil, fmt.Errorf("ReadBlockReceiptsCacheV2: deserialize %d, len(v)=%d, %w", blockNum, len(v), err)
		}
		x := (*types.Receipt)(receipt)
		if int(x.TransactionIndex) != len(res) {
			return nil, nil
		}
		res = append(res, x)
	}
	return res, nil
}
