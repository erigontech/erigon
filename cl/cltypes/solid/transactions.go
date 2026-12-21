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

package solid

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/ssz"
)

type TransactionsSSZ struct {
	underlying [][]byte    // underlying transaction list
	root       common.Hash // root
	// Replaced on mutation, so a hash that loaded the old pointer cannot fill the new cache.
	progressiveRoot           *atomic.Pointer[[32]byte]
	maxBytesPerTransaction    uint64
	maxTransactionsPerPayload uint64
	maxEncodedBytes           uint64
}

const transactionOffsetSize = 4

func (t *TransactionsSSZ) UnmarshalJSON(buf []byte) error {
	t.root = common.Hash{}
	decoder := json.NewDecoder(bytes.NewReader(buf))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != '[' {
		return errors.New("expected JSON array")
	}
	transactions := make([][]byte, 0, int(min(t.maxTransactions(), 16)))
	var encodedSize uint64
	for decoder.More() {
		if uint64(len(transactions)) >= t.maxTransactions() {
			return fmt.Errorf("transactions exceed decoder resource limit %d", t.maxTransactions())
		}
		var encoded json.RawMessage
		if err := decoder.Decode(&encoded); err != nil {
			return err
		}
		encoded = bytes.TrimSpace(encoded)
		if len(encoded) > 4 && uint64((len(encoded)-4+1)/2) > t.maxBytes() {
			return fmt.Errorf("transaction %d exceeds decoder byte limit %d", len(transactions), t.maxBytes())
		}
		var transaction hexutil.Bytes
		if err := json.Unmarshal(encoded, &transaction); err != nil {
			return err
		}
		encodedSize += transactionOffsetSize + uint64(len(transaction))
		if t.maxEncodedBytes != 0 && encodedSize > t.maxEncodedBytes {
			return fmt.Errorf("transactions exceed decoder byte limit %d", t.maxEncodedBytes)
		}
		transactions = append(transactions, transaction)
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	if err := requireJSONEOF(decoder); err != nil {
		return err
	}
	t.progressiveRoot = new(atomic.Pointer[[32]byte])
	t.underlying = transactions
	return nil
}

func (t TransactionsSSZ) MarshalJSON() ([]byte, error) {
	tmp := make([]hexutil.Bytes, 0, len(t.underlying))
	for _, tx := range t.underlying {
		tmp = append(tmp, tx)
	}
	return json.Marshal(tmp)
}

func (t *TransactionsSSZ) Clone() clonable.Clonable {
	if t == nil {
		return &TransactionsSSZ{}
	}
	return &TransactionsSSZ{
		maxBytesPerTransaction:    t.maxBytesPerTransaction,
		maxTransactionsPerPayload: t.maxTransactionsPerPayload,
		maxEncodedBytes:           t.maxEncodedBytes,
	}
}

func (*TransactionsSSZ) Static() bool {
	return false
}

func (t *TransactionsSSZ) DecodeSSZ(buf []byte, _ int) error {
	if t.maxEncodedBytes != 0 && uint64(len(buf)) > t.maxEncodedBytes {
		return errors.Join(ssz.ErrTooBigList, fmt.Errorf("TransactionsSSZ: encoded length %d exceeds limit %d", len(buf), t.maxEncodedBytes))
	}
	if len(buf) == 0 {
		t.root = common.Hash{}
		t.progressiveRoot = new(atomic.Pointer[[32]byte])
		t.underlying = nil
		return nil
	}
	if len(buf) < 4 {
		return ssz.ErrLowBufferSize
	}
	t.root = common.Hash{}
	firstOffset := ssz.DecodeOffset(buf[:4])
	if firstOffset%4 != 0 {
		return ssz.ErrBadOffset
	}
	length := firstOffset / 4
	if length == 0 {
		return ssz.ErrBadOffset
	}
	maxTransactionsPerPayload := t.maxTransactions()
	if uint64(length) > maxTransactionsPerPayload {
		return errors.Join(ssz.ErrTooBigList, fmt.Errorf("TransactionsSSZ: expected at most %d transactions, got %d", maxTransactionsPerPayload, length))
	}
	if uint32(len(buf)) < firstOffset {
		return ssz.ErrLowBufferSize
	}
	maxBytesPerTransaction := t.maxBytes()
	t.progressiveRoot = new(atomic.Pointer[[32]byte])
	t.underlying = make([][]byte, length)
	for i := range length {
		offsetPosition := i * 4
		startTx := ssz.DecodeOffset(buf[offsetPosition:])
		if startTx < firstOffset {
			return ssz.ErrBadOffset
		}
		var endTx uint32
		if i == length-1 {
			endTx = uint32(len(buf))
		} else {
			endTx = ssz.DecodeOffset(buf[offsetPosition+4:])
		}
		if endTx < startTx {
			return ssz.ErrBadOffset
		}
		if len(buf) < int(endTx) {
			return ssz.ErrLowBufferSize
		}
		if uint64(endTx-startTx) > maxBytesPerTransaction {
			return errors.Join(ssz.ErrTooBigList, fmt.Errorf("TransactionsSSZ: transaction[%d] length %d exceeds limit %d", i, endTx-startTx, maxBytesPerTransaction))
		}
		t.underlying[i] = buf[startTx:endTx]
	}
	return nil
}

func (t *TransactionsSSZ) EncodeSSZ(buf []byte) (dst []byte, err error) {
	dst = buf
	txOffset := len(t.underlying) * 4
	for _, tx := range t.underlying {
		dst = append(dst, ssz.OffsetSSZ(uint32(txOffset))...)
		txOffset += len(tx)
	}
	// Write all transactions
	for _, tx := range t.underlying {
		dst = append(dst, tx...)
	}
	return dst, nil
}

// ValidateBounds checks transaction count and per-transaction byte limits.
func (t *TransactionsSSZ) ValidateBounds(maxTransactions, maxBytesPerTransaction uint64) error {
	if maxTransactions == 0 {
		maxTransactions = clparams.MaxTransactionsPerPayloadDefault
	}
	if maxBytesPerTransaction == 0 {
		maxBytesPerTransaction = clparams.MaxBytesPerTransactionDefault
	}
	if uint64(len(t.underlying)) > maxTransactions {
		return fmt.Errorf("too many transactions: got %d, max %d", len(t.underlying), maxTransactions)
	}
	for i, transaction := range t.underlying {
		if uint64(len(transaction)) > maxBytesPerTransaction {
			return fmt.Errorf("transaction %d is too large: got %d bytes, max %d", i, len(transaction), maxBytesPerTransaction)
		}
	}
	return nil
}

func (t *TransactionsSSZ) HashSSZ() ([32]byte, error) {
	var err error
	if t.root != (common.Hash{}) {
		return t.root, nil
	}
	t.root, err = merkle_tree.TransactionsListRoot(t.underlying)
	return t.root, err
}

func (t *TransactionsSSZ) HashSSZProgressive() ([32]byte, error) {
	rootCache := t.progressiveRoot
	if rootCache != nil {
		if root := rootCache.Load(); root != nil {
			return *root, nil
		}
	}
	roots := make([][32]byte, len(t.underlying))
	for i, transaction := range t.underlying {
		root, err := merkle_tree.ProgressiveBasicListRoot(transaction, uint64(len(transaction)))
		if err != nil {
			return [32]byte{}, err
		}
		roots[i] = root
	}
	root, err := merkle_tree.ProgressiveListRoot(roots, uint64(len(roots)))
	if err != nil {
		return [32]byte{}, err
	}
	if rootCache != nil {
		rootCache.CompareAndSwap(nil, &root)
	}
	return root, nil
}

func (t *TransactionsSSZ) EncodingSizeSSZ() (size int) {
	if t == nil {
		return 0
	}
	for _, tx := range t.underlying {
		size += len(tx) + 4
	}
	return
}

func NewTransactionsSSZFromTransactions(txs [][]byte) *TransactionsSSZ {
	return NewTransactionsSSZFromTransactionsWithLimits(txs, 0, 0)
}

// NewTransactionsSSZFromTransactionsWithLimits constructs transactions with decoder resource limits.
func NewTransactionsSSZFromTransactionsWithLimits(txs [][]byte, maxTransactionsPerPayload, maxBytesPerTransaction uint64) *TransactionsSSZ {
	return &TransactionsSSZ{
		progressiveRoot:           new(atomic.Pointer[[32]byte]),
		underlying:                txs,
		maxTransactionsPerPayload: maxTransactionsPerPayload,
		maxBytesPerTransaction:    maxBytesPerTransaction,
	}
}

func NewTransactionsSSZWithLimits(maxTransactionsPerPayload, maxBytesPerTransaction uint64) *TransactionsSSZ {
	return &TransactionsSSZ{
		progressiveRoot:           new(atomic.Pointer[[32]byte]),
		maxTransactionsPerPayload: maxTransactionsPerPayload,
		maxBytesPerTransaction:    maxBytesPerTransaction,
	}
}

func NewProgressiveTransactionsSSZ() *TransactionsSSZ {
	return NewProgressiveTransactionsSSZWithLimit(clparams.MaxTransactionsPerPayloadDefault)
}

func NewProgressiveTransactionsSSZWithLimit(maxTransactionsPerPayload uint64) *TransactionsSSZ {
	return &TransactionsSSZ{
		progressiveRoot:           new(atomic.Pointer[[32]byte]),
		maxTransactionsPerPayload: maxTransactionsPerPayload,
		maxBytesPerTransaction:    clparams.MaxChunkSize,
		maxEncodedBytes:           clparams.MaxChunkSize,
	}
}

func NewProgressiveTransactionsSSZFromTransactions(txs [][]byte) *TransactionsSSZ {
	transactions := NewProgressiveTransactionsSSZ()
	transactions.underlying = txs
	return transactions
}

func (t *TransactionsSSZ) ValidateProgressiveBounds(maxTransactions uint64) error {
	if size := uint64(t.EncodingSizeSSZ()); size > clparams.MaxChunkSize {
		return fmt.Errorf("transactions encoding size %d exceeds max %d", size, clparams.MaxChunkSize)
	}
	return t.ValidateBounds(maxTransactions, clparams.MaxChunkSize)
}

func (t *TransactionsSSZ) maxTransactions() uint64 {
	if t.maxTransactionsPerPayload != 0 {
		return t.maxTransactionsPerPayload
	}
	return clparams.MaxTransactionsPerPayloadDefault
}

func (t *TransactionsSSZ) maxBytes() uint64 {
	if t.maxBytesPerTransaction != 0 {
		return t.maxBytesPerTransaction
	}
	return clparams.MaxBytesPerTransactionDefault
}

func (t *TransactionsSSZ) UnderlyngReference() [][]byte {
	return t.underlying
}

func (t *TransactionsSSZ) Len() int {
	if t == nil {
		return 0
	}
	return len(t.underlying)
}

func (t *TransactionsSSZ) ForEach(fn func(tx []byte, idx int, total int) bool) {
	if t == nil {
		return
	}
	for idx, tx := range t.underlying {
		ok := fn(tx, idx, len(t.underlying))
		if !ok {
			break
		}
	}
}
