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
	"fmt"
	"io"
	"slices"
	"sync"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
)

type DerivableList interface {
	Len() int
	EncodeIndex(i int, w *bytes.Buffer)
}

func DeriveSha(list DerivableList) common.Hash {
	if list.Len() < 1 {
		return empty.RootHash
	}

	var curr bytes.Buffer
	var succ bytes.Buffer
	var value bytes.Buffer

	hb := trie.NewHashBuilder(false)

	hb.Reset()
	curr.Reset()
	succ.Reset()

	hexWriter := &hexWriter{&succ}

	var groups, branches, hashes []uint16
	var leafData trie.GenStructStepLeafData

	traverseInLexOrder(list, func(i int, next int) {
		curr.Reset()
		curr.Write(succ.Bytes())
		succ.Reset()

		if next >= 0 {
			encodeUint(uint(next), hexWriter)
			if err := hexWriter.Commit(); err != nil {
				panic(fmt.Errorf("fatal in DeriveSha: %w", err))
			}
		}

		value.Reset()

		if curr.Len() > 0 {
			list.EncodeIndex(i, &value)
			leafData.Value = rlp.RlpEncodedBytes(value.Bytes())
			groups, branches, hashes, _ = trie.GenStructStep(retain, curr.Bytes(), succ.Bytes(), hb, nil /* hashCollector */, &leafData, groups, branches, hashes, false)
		}
	})

	hash, _ := hb.RootHash()
	return hash
}

type bytesWriter interface {
	WriteByte(byte) error
}

// hexTapeWriter hex-encodes data and writes it directly to a tape.
type hexWriter struct {
	w io.ByteWriter
}

func (w *hexWriter) WriteByte(b byte) error {
	if err := w.w.WriteByte(b / 16); err != nil {
		return err
	}
	return w.w.WriteByte(b % 16)
}

func (w *hexWriter) Commit() error {
	return w.w.WriteByte(16)
}

func adjustIndex(i int, l int) int {
	if i >= 0 && i < 127 && i < l-1 {
		return i + 1
	} else if i == 127 || (i < 127 && i >= l-1) {
		return 0
	}
	return i
}

// traverseInLexOrder traverses the list indices in the order suitable for HashBuilder.
// HashBuilder requires keys to be in the lexicographical order. Our keys are unit indices in RLP encoding in hex.
// In RLP encoding 0 is 0080 where 1 is 000110, 2 is 000210, etc up until 128 which is 0801080010.
// So, knowing that we can order indices in the right order even w/o really sorting them. Only 0 is misplaced, and should take the position after 127.
// So, in the end we transform [0,...,127,128,...n] to [1,...,127,0,128,...,n] which will be [000110....070f10, 080010, 0801080010....] in hex encoding.
func traverseInLexOrder(list DerivableList, traverser func(int, int)) {
	for i := -1; i < list.Len(); i++ {
		adjustedIndex := adjustIndex(i, list.Len())
		nextIndex := i + 1
		if nextIndex >= list.Len() {
			nextIndex = -1
		}
		nextIndex = adjustIndex(nextIndex, list.Len())

		traverser(adjustedIndex, nextIndex)
	}
}

func retain(_ []byte) bool {
	return false
}

func encodeUint(i uint, buffer bytesWriter) {
	if i == 0 {
		_ = buffer.WriteByte(byte(rlp.EmptyStringCode))
		return
	}

	if i < 128 {
		_ = buffer.WriteByte(byte(i))
		return
	}

	size := intsize(i)
	_ = buffer.WriteByte(rlp.EmptyStringCode + byte(size))
	for j := 1; j <= size; j++ {
		shift := uint((size - j) * 8)
		w := byte(i >> shift)
		_ = buffer.WriteByte(w)
	}
}

// intsize computes the minimum number of bytes required to store i.
func intsize(i uint) (size int) {
	for size = 1; ; size++ {
		if i >>= 8; i == 0 {
			return size
		}
	}
}

func RawRlpHash(rawRlpData rlp.RawValue) common.Hash {
	return crypto.Keccak256Hash(rawRlpData)
}

// TransactionHashFromEncoding returns the hash of a transaction in any encoding DecodeTransaction accepts.
func TransactionHashFromEncoding(enc []byte) (common.Hash, error) {
	binary, err := BinaryFromStoredTxn(enc)
	if err != nil {
		return common.Hash{}, err
	}
	return crypto.Keccak256Hash(binary), nil
}

// IsBuiltinTransactionEncoding reports whether stored, optionally wrapped in an RLP string, carries a
// built-in wire type, so that its hash is the keccak of its binary form once it decodes. It does not
// check the fields: a caller decodes the transaction to validate it.
func IsBuiltinTransactionEncoding(stored []byte) bool {
	binary := stored
	if TypedTransactionMarshalledAsRlpString(stored) {
		var err error
		if binary, _, err = rlp.SplitString(stored); err != nil {
			return false
		}
		return len(binary) > 0 && binary[0] != LegacyTxType && builtinTxType(binary[0])
	}
	if len(binary) == 0 {
		return false
	}
	return binary[0] >= 0xc0 || binary[0] != LegacyTxType && builtinTxType(binary[0])
}

// TxnEncodings hashes the stored encodings of a block's transactions and caches the hashes on
// the decoded txns, so Hash() neither re-encodes nor hashes again. With a four-lane keccak kernel
// the encodings are copied into buf and hashed with SumMany256 every txnEncodingsBatch bytes;
// without one, SumMany256 is a Sum256 loop, so each encoding is hashed when it is added, uncopied.
type TxnEncodings struct {
	batch  bool
	buf    []byte
	msgs   [][]byte   // the encodings not hashed yet: slices of buf, or of its older arrays if it grew
	hashes [][32]byte // one per added encoding, a new slice per TxnEncodings; CacheHashes leaves txns pointing into it
}

// txnEncodingsBatch is how many bytes of encodings are hashed in one SumMany256 call: above
// the txns of almost every mainnet block (p99 366 KiB, 6 of the last 10,000 blocks above 512 KiB),
// so a block is hashed in one call, and small enough to stay in L2. buf grows to at most this plus one txn.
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

// Add takes stored, the encoding of the next transaction: only its RLP string wrapper, if any, is
// removed, and its fields are not checked, so a caller validates the transaction before it uses the hash.
func (e *TxnEncodings) Add(stored []byte) error {
	binary := stored
	if TypedTransactionMarshalledAsRlpString(stored) {
		var err error
		if binary, _, err = rlp.SplitString(stored); err != nil {
			return err
		}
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

// Hashes returns the hashes of all encodings added so far, in add order. The caller must not change
// them; they stay valid after Release.
func (e *TxnEncodings) Hashes() [][32]byte {
	if len(e.msgs) > 0 {
		e.hashBatch()
	}
	return e.hashes
}

// hashBatch hashes the encodings added since the last batch and empties buf.
func (e *TxnEncodings) hashBatch() {
	n := len(e.hashes)
	e.hashes = slices.Grow(e.hashes, len(e.msgs))[:n+len(e.msgs)]
	keccak.SumMany256(e.msgs, e.hashes[n:])
	clear(e.msgs)
	e.buf, e.msgs = e.buf[:0], e.msgs[:0]
}

// CacheHashes sets the cached hash of txs[i] to the hash of the i-th added encoding.
func (e *TxnEncodings) CacheHashes(txs []Transaction) {
	hashes := e.Hashes()
	for i, txn := range txs[:len(hashes)] {
		txn.setCachedHash((*common.Hash)(&hashes[i]))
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
