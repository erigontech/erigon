// Copyright 2014 The go-ethereum Authors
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

package types

import (
	"bytes"
	"io"
	"slices"
	"sync"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
)

type DerivableList interface {
	Len() int
	EncodeIndex(i int, w *bytes.Buffer)
}

func DeriveSha(list DerivableList) common.Hash {
	return trie.DeriveListRoot(list.Len(), list.EncodeIndex)
}

func RawRlpHash(rawRlpData rlp.RawValue) common.Hash {
	return crypto.Keccak256Hash(rawRlpData)
}

// TransactionHashFromEncoding returns the ID of a binary or RLP-wrapped transaction.
// [FrameTransaction.Hash] needs the claim headers and witnesses separately.
func TransactionHashFromEncoding(enc []byte) (common.Hash, error) {
	binary, err := BinaryFromStoredTxn(enc)
	if err != nil {
		return common.Hash{}, err
	}
	if binary[0] == FrameTxType {
		txn, err := DecodeTransaction(binary)
		if err != nil {
			return common.Hash{}, err
		}
		return txn.Hash(), nil
	}
	return crypto.Keccak256Hash(binary), nil
}

// DecodeTransactionHashed is DecodeTransaction for a stored encoding that also caches the
// transaction's ID hashed from enc, so Hash() does not encode the transaction again.
func DecodeTransactionHashed(enc []byte) (Transaction, error) {
	binary, err := BinaryFromStoredTxn(enc)
	if err != nil {
		return nil, err
	}
	txn, err := DecodeTransaction(binary)
	if err != nil || binary[0] == FrameTxType {
		return txn, err
	}
	hash := common.Hash(keccak.Sum256(binary))
	txn.setCachedHash(&hash)
	return txn, nil
}

// TxnEncodings collects the IDs of a block's transactions. For ordinary transactions,
// it hashes the stored binary encodings in batches when a four-lane Keccak kernel is available.
// With a single lane it hashes each encoding as it is added, without copying it.
type TxnEncodings struct {
	batch  bool
	buf    []byte
	msgs   [][]byte   // the encodings not hashed yet: slices of buf, or of its older arrays if it grew
	hashes [][32]byte // one per added encoding; a new slice per block, its txns keep pointers into it
}

// txnEncodingsBatch is the target size for one SumMany256 call. Most mainnet blocks
// of ordinary transactions fit in one batch (p99 366 KiB, 6 of 10,000 above 512 KiB).
// The target fits in L2 cache. The buffer can exceed it by up to one transaction.
const txnEncodingsBatch = 512 << 10

// maxPooledTxnEncodings bounds the buffer a TxnEncodings keeps for reuse, so one huge
// transaction does not pin its memory.
const maxPooledTxnEncodings = 4 << 20

var txnEncodingsPool = sync.Pool{New: func() any { return new(TxnEncodings) }}

// NewTxnEncodings returns an empty TxnEncodings for a block of up to n txns; Release hands its
// buffers to the next one.
func NewTxnEncodings(n int) *TxnEncodings {
	return newTxnEncodings(n, keccak.SumManyLanes() > 1)
}

func newTxnEncodings(n int, batch bool) *TxnEncodings {
	e := txnEncodingsPool.Get().(*TxnEncodings)
	e.batch = batch
	e.hashes = make([][32]byte, 0, n)
	return e
}

// reset empties e for the next block. It is false when e keeps a buffer too large to reuse.
func (e *TxnEncodings) reset() bool {
	clear(e.msgs)
	e.msgs, e.hashes = e.msgs[:0], nil
	if cap(e.buf) > maxPooledTxnEncodings {
		e.buf = nil
		return false
	}
	e.buf = e.buf[:0]
	return true
}

// Release ends the use of e.
func (e *TxnEncodings) Release() {
	if e.reset() {
		txnEncodingsPool.Put(e)
	}
}

// Add takes the stored bytes and the transaction decoded from them. Callers
// that only need IDs can pass the result of BinaryFromStoredTxn and a nil txn.
func (e *TxnEncodings) Add(stored []byte, txn Transaction) error {
	binary := stored
	if TypedTransactionMarshalledAsRlpString(stored) {
		var err error
		if binary, _, err = rlp.SplitString(stored); err != nil {
			return err
		}
	}
	if len(binary) > 0 && binary[0] == FrameTxType {
		if txn == nil {
			var err error
			txn, err = DecodeTransaction(binary)
			if err != nil {
				return err
			}
		}
		// Keep IDs in block order even when earlier transactions are still queued.
		if len(e.msgs) > 0 {
			e.hashBatch()
		}
		e.hashes = append(e.hashes, txn.Hash())
		return nil
	}
	if !e.batch {
		e.hashes = append(e.hashes, keccak.Sum256(binary))
		return nil
	}
	start := len(e.buf)
	e.buf = append(e.buf, binary...)
	e.msgs = append(e.msgs, e.buf[start:])
	if len(e.buf) >= txnEncodingsBatch {
		e.hashBatch()
	}
	return nil
}

// hashBatch hashes the encodings added since the last batch and empties buf.
func (e *TxnEncodings) hashBatch() {
	n := len(e.hashes)
	e.hashes = slices.Grow(e.hashes, len(e.msgs))[:n+len(e.msgs)]
	keccak.SumMany256(e.msgs, e.hashes[n:])
	clear(e.msgs)
	e.buf, e.msgs = e.buf[:0], e.msgs[:0]
}

// Hashes returns the transaction IDs in the order they were added.
func (e *TxnEncodings) Hashes() []common.Hash {
	if len(e.msgs) > 0 {
		e.hashBatch()
	}
	hashes := make([]common.Hash, len(e.hashes))
	for i := range e.hashes {
		hashes[i] = e.hashes[i]
	}
	return hashes
}

// CacheHashes sets the cached hash of txs[i] to the ID of the i-th transaction passed to Add.
func (e *TxnEncodings) CacheHashes(txs []Transaction) {
	if len(e.msgs) > 0 {
		e.hashBatch()
	}
	for i, txn := range txs[:len(e.hashes)] {
		txn.setCachedHash((*common.Hash)(&e.hashes[i]))
	}
}

func RlpHash(x any) common.Hash {
	sha := crypto.NewKeccakState()
	rlp.Encode(sha, x) //nolint:errcheck
	h := crypto.FinalizeHash(sha)
	crypto.ReturnToPool(sha)
	return h
}

// prefixSlices contains one-byte slices for all possible prefix values (0–255).
// Each entry is pre-allocated once during init so we can write a single prefix
// byte into the hasher without creating a new slice every time.
// This avoids per-call heap allocations when hashing prefixed payloads.
var prefixSlices [256][]byte

func init() {
	for i := range prefixSlices {
		prefixSlices[i] = []byte{byte(i)}
	}
}

// prefixedRlpHash writes the prefix into the hasher before rlp-encoding the
// given interface. It's used for typed transactions.
func prefixedRlpHash(prefix byte, x any) common.Hash {
	sha := crypto.NewKeccakState()
	defer crypto.ReturnToPool(sha)
	sha.Write(prefixSlices[prefix]) //nolint:errcheck
	if err := rlp.Encode(sha, x); err != nil {
		panic(err)
	}
	return crypto.FinalizeHash(sha)
}

// rlpPayloadHash hashes keccak256 of whatever encode writes, using a pooled
// hasher and scratch buffer so callers avoid the reflection-based RlpHash.
func rlpPayloadHash(encode func(w io.Writer, buf []byte) error) common.Hash {
	sha := crypto.NewKeccakState()
	defer crypto.ReturnToPool(sha)
	buf := rlp.NewEncodingBuf()
	defer buf.Release()
	if err := encode(sha, buf[:]); err != nil {
		panic(err)
	}
	return crypto.FinalizeHash(sha)
}

// prefixedPayloadHash hashes keccak256(prefix || payload).
func prefixedPayloadHash(prefix byte, encode func(w io.Writer, buf []byte) error) common.Hash {
	return rlpPayloadHash(func(w io.Writer, buf []byte) error {
		if _, err := w.Write(prefixSlices[prefix]); err != nil {
			return err
		}
		return encode(w, buf)
	})
}
