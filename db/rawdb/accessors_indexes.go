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
	"encoding/binary"
	"math"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
)

// TxLookupBucketBlocks is the number of blocks whose transactions share a key prefix in kv.TxLookup.
const TxLookupBucketBlocks = 1_000

// TxLookupKey is ^(blockNum/TxLookupBucketBlocks) + txnHash: new blocks come first, old ones are one key range at the end.
func TxLookupKey(blockNum uint64, txnHash common.Hash) []byte {
	k := make([]byte, 4, 4+len(txnHash))
	binary.BigEndian.PutUint32(k, ^uint32(blockNum/TxLookupBucketBlocks))
	return append(k, txnHash[:]...)
}

// ReadTxLookupEntry retrieves the positional metadata associated with a transaction
// hash to allow retrieving the transaction or receipt by hash.
// It does one seek per bucket in the table, newest first.
func ReadTxLookupEntry(tx kv.Tx, txnHash common.Hash) (blockNumber *uint64, txNum *uint64, err error) {
	c, err := tx.Cursor(kv.TxLookup)
	if err != nil {
		return nil, nil, err
	}
	defer c.Close()
	seek := append(make([]byte, 4, 4+len(txnHash)), txnHash[:]...)
	for {
		k, v, err := c.Seek(seek)
		if err != nil {
			return nil, nil, err
		}
		if k == nil {
			return nil, nil, nil
		}
		if bytes.Equal(k, seek) {
			if len(v) != 16 {
				return nil, nil, nil
			}
			blockNum, num := binary.BigEndian.Uint64(v[:8]), binary.BigEndian.Uint64(v[8:])
			return &blockNum, &num, nil
		}
		bucket := binary.BigEndian.Uint32(k)
		if bucket == binary.BigEndian.Uint32(seek) {
			if bucket == math.MaxUint32 { // the bucket of block 0
				return nil, nil, nil
			}
			bucket++
		}
		binary.BigEndian.PutUint32(seek, bucket)
	}
}

// WriteTxLookupEntries stores a positional metadata for every transaction from
// a block, enabling hash based transaction and receipt lookups.
func WriteTxLookupEntries(db kv.Putter, block *types.Block, txNum uint64) {
	data := make([]byte, 16)
	for i, txn := range block.Transactions() {
		binary.BigEndian.PutUint64(data[:8], block.NumberU64())
		binary.BigEndian.PutUint64(data[8:], txNum+uint64(i)+1)

		if err := db.Put(kv.TxLookup, TxLookupKey(block.NumberU64(), txn.Hash()), data); err != nil {
			log.Crit("Failed to store transaction lookup entry", "err", err)
		}
	}
}

// DeleteTxLookupEntry removes all transaction data associated with a hash.
func DeleteTxLookupEntry(db kv.Putter, hash common.Hash) error {
	return db.Delete(kv.TxLookup, hash[:])
}
