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

package types

import (
	"encoding/binary"
	"os"
	"sync/atomic"
	"unsafe"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/secp256k1"
)

const senderCacheLen = 1 << 17

// senderBucket is a seqlock like the keccak cache bucket: seq is odd while a writer fills it, and a
// reader that sees seq change discards what it read. 8+32+20 bytes padded to 64: one cache line.
type senderBucket struct {
	seq    atomic.Uint64
	hash   [4]atomic.Uint64
	sender [2]atomic.Uint64
	tail   atomic.Uint32
	_      [4]byte
}

var _ = [1]struct{}{}[unsafe.Sizeof(senderBucket{})-64]

// SenderCache maps a tx hash to the sender recovered from that tx's signature.
// A nil *SenderCache recovers every sender.
type SenderCache struct {
	buckets *[senderCacheLen]senderBucket
}

func NewSenderCache() *SenderCache {
	return &SenderCache{buckets: new([senderCacheLen]senderBucket)}
}

var nodeSenderCache = NewSenderCache()

// NodeSenderCache is the node's one sender cache, shared by the txpool and block sender recovery.
func NodeSenderCache() *SenderCache { return nodeSenderCache }

// PrefaultSenderCache writes every page of the node's sender cache once, so the first blocks after a
// start do not pay a page fault per cold page.
func PrefaultSenderCache() { nodeSenderCache.prefault() }

func (c *SenderCache) prefault() {
	perPage := max(1, os.Getpagesize()/int(unsafe.Sizeof(senderBucket{})))
	for i := 0; i < len(c.buckets); i += perPage {
		c.buckets[i].seq.CompareAndSwap(0, 0)
	}
}

func (c *SenderCache) bucket(hash *common.Hash) *senderBucket {
	return &c.buckets[binary.LittleEndian.Uint64(hash[:8])&(senderCacheLen-1)]
}

func (c *SenderCache) get(hash *common.Hash) (accounts.Address, bool) {
	b := c.bucket(hash)
	seq := b.seq.Load()
	if seq&1 != 0 {
		return accounts.NilAddress, false
	}
	for i := range b.hash {
		if b.hash[i].Load() != binary.LittleEndian.Uint64(hash[i*8:]) {
			return accounts.NilAddress, false
		}
	}
	var a common.Address
	binary.LittleEndian.PutUint64(a[0:], b.sender[0].Load())
	binary.LittleEndian.PutUint64(a[8:], b.sender[1].Load())
	binary.LittleEndian.PutUint32(a[16:], b.tail.Load())
	if b.seq.Load() != seq {
		return accounts.NilAddress, false
	}
	return accounts.InternAddress(a), true
}

func (c *SenderCache) put(hash *common.Hash, sender accounts.Address) {
	b := c.bucket(hash)
	seq := b.seq.Load()
	if seq&1 != 0 || !b.seq.CompareAndSwap(seq, seq+1) {
		return
	}
	for i := range b.hash {
		b.hash[i].Store(binary.LittleEndian.Uint64(hash[i*8:]))
	}
	a := sender.Value()
	b.sender[0].Store(binary.LittleEndian.Uint64(a[0:]))
	b.sender[1].Store(binary.LittleEndian.Uint64(a[8:]))
	b.tail.Store(binary.LittleEndian.Uint32(a[16:]))
	b.seq.Store(seq + 2)
}

func (c *SenderCache) Sender(context *secp256k1.Context, signer *Signer, txn Transaction) (accounts.Address, error) {
	return signer.senderWithCache(context, txn, c, false)
}

// Recover is Signer.Sender that keeps the recovered sender for later Sender calls.
func (c *SenderCache) Recover(signer *Signer, txn Transaction) (accounts.Address, error) {
	return signer.senderWithCache(secp256k1.DefaultContext, txn, c, true)
}

// RecoverHashed is Recover for a txn whose hash the caller computed from its encoding.
func (c *SenderCache) RecoverHashed(signer *Signer, txn Transaction, hash common.Hash) (accounts.Address, error) {
	txn.setCachedHash(&hash)
	return c.Recover(signer, txn)
}

func (c *SenderCache) recoverPlain(context *secp256k1.Context, txn Transaction, chainID, r, s, v *uint256.Int, homestead, fill bool) (accounts.Address, error) {
	if c == nil {
		return recoverPlain(context, txn.SigningHash(chainID), r, s, v, homestead)
	}
	if _, err := plainSignatureV(r, s, v, homestead); err != nil {
		return accounts.NilAddress, err
	}
	// The tx hash covers the signature, so a hit means the same signature and the same sender.
	hash := txn.Hash()
	if sender, ok := c.get(&hash); ok {
		return sender, nil
	}
	sender, err := recoverPlain(context, txn.SigningHash(chainID), r, s, v, homestead)
	if err == nil && fill {
		c.put(&hash, sender)
	}
	return sender, err
}
