// Copyright 2026 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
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

package leansphincs

import (
	"encoding/binary"

	keccak "github.com/erigontech/fastkeccak"
)

// n is the byte length of a hash value, a Merkle node and the public seed P.
const n = 18

// node is an 18-byte hash value.
type node = [n]byte

// Address types. All but adrsEncoding are defined by FIPS 205.
const (
	adrsChain     byte = 0 // one step along a WOTS+C chain
	adrsWotsPk    byte = 1 // Merkle leaf of a one-time key, from its chain ends
	adrsTree      byte = 2 // Merkle node of the hypertree
	adrsForsTree  byte = 3 // FORS leaf or node
	adrsForsRoots byte = 4 // FORS public key, from the roots of its trees
	adrsEncoding  byte = 7 // WOTS+C digits a one-time key signs
)

// Layout of the tweakable hash input P || ADRSc || message, where ADRSc is the
// 22-byte compressed address of FIPS 205 (Section 11.2): layer (1 byte), tree
// (8), type (1), then the key pair and two words (4 each), big-endian.
const (
	offLayer   = n
	offTree    = n + 1
	offType    = n + 9
	offKeyPair = n + 10
	offWord2   = n + 14 // chain index or tree height
	offWord3   = n + 18 // chain position or node index
	offMsg     = n + 22
)

// Reuse the Keccak state and input buffer across all hashes in one verification.
// The largest input includes all 36 chain ends of a one-time key.
type hasher struct {
	kh  keccak.Hasher
	buf [offMsg + chains*n]byte
	out [32]byte
}

func newHasher(pubSeed []byte) *hasher {
	var h hasher
	copy(h.buf[:n], pubSeed)
	return &h
}

func (h *hasher) setAdrs(layer byte, tree uint64, typ byte, keyPair, word2, word3 uint32) {
	h.buf[offLayer] = layer
	binary.BigEndian.PutUint64(h.buf[offTree:], tree)
	h.buf[offType] = typ
	binary.BigEndian.PutUint32(h.buf[offKeyPair:], keyPair)
	binary.BigEndian.PutUint32(h.buf[offWord2:], word2)
	binary.BigEndian.PutUint32(h.buf[offWord3:], word3)
}

// keccak is Keccak-256 of the input buffer up to the msgLen message bytes at
// buf[offMsg:], written to h.out.
func (h *hasher) keccak(msgLen int) {
	h.kh.Reset()
	_, _ = h.kh.Write(h.buf[:offMsg+msgLen])
	_, _ = h.kh.Read(h.out[:])
}

// th is the tweakable hash: the first n bytes of Keccak-256(P || ADRSc || msg).
func (h *hasher) th(msgLen int) (out node) {
	h.keccak(msgLen)
	copy(out[:], h.out[:n])
	return out
}

// thNode hashes one node under the current address.
func (h *hasher) thNode(v *node) node {
	copy(h.buf[offMsg:], v[:])
	return h.th(n)
}

// thPair hashes the concatenation of two nodes under the current address.
func (h *hasher) thPair(left, right []byte) node {
	copy(h.buf[offMsg:], left)
	copy(h.buf[offMsg+n:], right)
	return h.th(2 * n)
}

// climb computes a Merkle root from a node at index and its siblings; adrs
// sets the address of the node at height z and index i.
func (h *hasher) climb(value node, index uint32, path []byte, adrs func(z, i uint32)) node {
	for z := uint32(1); len(path) > 0; z++ {
		adrs(z, index>>z)
		if (index>>(z-1))&1 == 0 {
			value = h.thPair(value[:], path[:n])
		} else {
			value = h.thPair(path[:n], value[:])
		}
		path = path[n:]
	}
	return value
}
