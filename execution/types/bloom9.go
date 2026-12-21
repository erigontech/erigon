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
	"encoding/binary"
	"fmt"
	"math/big"
	"unsafe"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
)

type bytesBacked interface {
	Bytes() []byte
}

const (
	// BloomByteLength represents the number of bytes used in a header log bloom.
	BloomByteLength = 256

	// BloomBitLength represents the number of bits used in a header log bloom.
	BloomBitLength = 8 * BloomByteLength
)

// Bloom represents a 2048 bit bloom filter.
type Bloom [BloomByteLength]byte

// BytesToBloom converts a byte slice to a bloom filter.
// It panics if b is not of suitable size.
func BytesToBloom(b []byte) Bloom {
	var bloom Bloom
	bloom.SetBytes(b)
	return bloom
}

func (b Bloom) IsEmpty() bool {
	var bb []uint64 = unsafe.Slice((*uint64)(unsafe.Pointer(&b[0])), BloomByteLength/8)
	for i := range BloomByteLength / 8 {
		if bb[i] != 0 {
			return false
		}
	}
	return true
}

// SetBytes sets the content of b to the given bytes.
// It panics if d is not of suitable size.
func (b *Bloom) SetBytes(d []byte) {
	if len(b) < len(d) {
		panic(fmt.Sprintf("bloom bytes too big %d %d", len(b), len(d)))
	}
	copy(b[BloomByteLength-len(d):], d)
}

// Add adds d to the filter. Future calls of Test(d) will return true.
func (b *Bloom) Add(d []byte) {
	var buf [6]byte
	b.add(d, &buf)
}

// add is internal version of Add, which takes a scratch buffer for reuse (needs to be at least 6 bytes)
func (b *Bloom) add(d []byte, buf *[6]byte) {
	i1, v1, i2, v2, i3, v3 := bloomValues(d, buf)
	b[i1] |= v1
	b[i2] |= v2
	b[i3] |= v3
}

// Big converts b to a big integer.
// Note: Converting a bloom filter to a big.Int and then calling GetBytes
// does not return the same bytes, since big.Int will trim leading zeroes
func (b Bloom) Big() *big.Int {
	return new(big.Int).SetBytes(b[:])
}

// Bytes returns the backing byte slice of the bloom
func (b Bloom) Bytes() []byte {
	return b[:]
}

// Test checks if the given topic is present in the bloom filter
func (b Bloom) Test(topic []byte) bool {
	var buf [6]byte
	i1, v1, i2, v2, i3, v3 := bloomValues(topic, &buf)
	return v1 == v1&b[i1] &&
		v2 == v2&b[i2] &&
		v3 == v3&b[i3]
}

// Or merges another bloom filter into b.
func (b *Bloom) Or(other *Bloom) {
	bb := unsafe.Slice((*uint64)(unsafe.Pointer(&b[0])), BloomByteLength/8)
	ob := unsafe.Slice((*uint64)(unsafe.Pointer(&other[0])), BloomByteLength/8)
	for i := range BloomByteLength / 8 {
		bb[i] |= ob[i]
	}
}

// MarshalText encodes b as a hex string with 0x prefix.
func (b Bloom) MarshalText() ([]byte, error) {
	return hexutil.Bytes(b[:]).MarshalText()
}

// AppendText implements encoding.TextAppender (alloc-free MarshalText).
func (b Bloom) AppendText(dst []byte) ([]byte, error) {
	return hexutil.Bytes(b[:]).AppendText(dst)
}

// UnmarshalText b as a hex string with 0x prefix.
func (b *Bloom) UnmarshalText(input []byte) error {
	return hexutil.UnmarshalFixedText("Bloom", input, b[:])
}

// MergedBloom ORs the per-receipt blooms together. Cheaper than CreateBloom
// when every receipt already carries its Bloom — callers must ensure that.
func (rs Receipts) MergedBloom() Bloom {
	var bin Bloom
	for _, receipt := range rs {
		bin.Or(&receipt.Bloom)
	}
	return bin
}

// CreateBloom hashes the address and topics of every log that the keccak cache misses in batches,
// so a four-lane keccak kernel takes four inputs per permutation. An input equal to the same field of the previous
// log sets the same bits and is skipped, as when one contract emits one event repeatedly.
func CreateBloom(receipts Receipts) Bloom {
	var bb bloomBatch
	var prev *Log
	for _, receipt := range receipts {
		for _, log := range receipt.Logs {
			if prev == nil || log.Address != prev.Address {
				bb.add(log.Address[:])
			}
			for i := range log.Topics {
				if prev == nil || i >= len(prev.Topics) || log.Topics[i] != prev.Topics[i] {
					bb.add(log.Topics[i][:])
				}
			}
			prev = log
		}
	}
	bb.flush()
	return bb.bloom
}

// bloomBatch collects bloom inputs and hashes them with one SumMany256 call per batch.
type bloomBatch struct {
	bloom  Bloom
	n      int
	msgs   [64][]byte
	hashes [64][32]byte
}

func (bb *bloomBatch) add(d []byte) {
	if h, ok := crypto.Keccak256Cached(d); ok {
		bb.bloom.setHashBits((*[32]byte)(&h))
		return
	}
	bb.msgs[bb.n] = d
	if bb.n++; bb.n == len(bb.msgs) {
		bb.flush()
	}
}

func (bb *bloomBatch) flush() {
	keccak.SumMany256(bb.msgs[:bb.n], bb.hashes[:bb.n])
	for i := range bb.n {
		bb.bloom.setHashBits(&bb.hashes[i])
		crypto.Keccak256CachePut(bb.msgs[i], bb.hashes[i])
	}
	clear(bb.msgs[:bb.n])
	bb.n = 0
}

// setHashBits sets the three bits that the keccak hash of an input selects.
func (b *Bloom) setHashBits(hash *[32]byte) {
	for i := 0; i < 6; i += 2 {
		bit := binary.BigEndian.Uint16(hash[i:]) & 0x7ff
		b[BloomByteLength-1-uint(bit>>3)] |= 1 << (bit & 7)
	}
}

// Bloom9 returns the bloom filter for the given data
func Bloom9(data []byte) []byte {
	var b Bloom
	b.SetBytes(data)
	return b.Bytes()
}

// bloomValues returns the bytes (index-value pairs) to set for the given data
func bloomValues(data []byte, hashbuf *[6]byte) (uint, byte, uint, byte, uint, byte) {
	hash := crypto.Keccak256Hash(data)
	copy(hashbuf[:], hash[:6])
	// The actual bits to flip
	v1 := byte(1 << (hashbuf[1] & 0x7))
	v2 := byte(1 << (hashbuf[3] & 0x7))
	v3 := byte(1 << (hashbuf[5] & 0x7))
	// The indices for the bytes to OR in
	i1 := BloomByteLength - uint((binary.BigEndian.Uint16(hashbuf[:])&0x7ff)>>3) - 1
	i2 := BloomByteLength - uint((binary.BigEndian.Uint16(hashbuf[2:])&0x7ff)>>3) - 1
	i3 := BloomByteLength - uint((binary.BigEndian.Uint16(hashbuf[4:])&0x7ff)>>3) - 1

	return i1, v1, i2, v2, i3, v3
}

// BloomLookup is a convenience-method to check presence int he bloom filter
func BloomLookup(bin Bloom, topic bytesBacked) bool {
	return bin.Test(topic.Bytes())
}
