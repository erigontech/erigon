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

// CacheHashFromEncoding sets the cached hash of txn to the hash of stored, its stored encoding.
func CacheHashFromEncoding(txn Transaction, stored []byte) error {
	h, err := TransactionHashFromEncoding(stored)
	if err != nil {
		return err
	}
	txn.setCachedHash(&h)
	return nil
}

// TxnEncodings collects the stored encodings of a block's transactions, so their hashes are
// computed in one batch instead of by a re-encode per Hash() call.
type TxnEncodings struct {
	buf    []byte
	ends   []int
	msgs   [][]byte
	hashes [][32]byte
}

// maxPooledTxnEncodings bounds the buffer a TxnEncodings keeps for reuse, so one block of huge
// transactions does not pin its memory.
const maxPooledTxnEncodings = 4 << 20

var txnEncodingsPool = sync.Pool{New: func() any { return new(TxnEncodings) }}

// NewTxnEncodings returns an empty TxnEncodings; Release hands its buffers to the next one.
func NewTxnEncodings() *TxnEncodings { return txnEncodingsPool.Get().(*TxnEncodings) }

// Release ends the use of e.
func (e *TxnEncodings) Release() {
	if cap(e.buf) > maxPooledTxnEncodings {
		return
	}
	e.buf, e.ends = e.buf[:0], e.ends[:0]
	txnEncodingsPool.Put(e)
}

// Add copies the hashed part of stored, the encoding of the next transaction.
func (e *TxnEncodings) Add(stored []byte) error {
	binary, err := BinaryFromStoredTxn(stored)
	if err != nil {
		return err
	}
	e.buf = append(e.buf, binary...)
	e.ends = append(e.ends, len(e.buf))
	return nil
}

// CacheHashes sets the cached hash of txs[i] to the hash of the i-th added encoding.
func (e *TxnEncodings) CacheHashes(txs []Transaction) {
	msgs := slices.Grow(e.msgs[:0], len(e.ends))[:len(e.ends)]
	start := 0
	for i, end := range e.ends {
		msgs[i], start = e.buf[start:end], end
	}
	hashes := slices.Grow(e.hashes[:0], len(msgs))[:len(msgs)]
	e.msgs, e.hashes = msgs, hashes
	keccak.SumMany256(msgs, hashes)
	slab := make([]common.Hash, len(hashes))
	for i, txn := range txs[:len(hashes)] {
		slab[i] = hashes[i]
		txn.setCachedHash(&slab[i])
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
