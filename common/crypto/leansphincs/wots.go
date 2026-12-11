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

// WOTS+C parameters: chains of chainLength positions (4-bit digits) whose
// digits must sum to targetSum, found by grinding a 4-byte counter.
const (
	chains      = 36
	chainLength = 16
	targetSum   = 340
	counterLen  = 4

	wotsSigSize = counterLen + chains*n
)

// digits are the chain positions a one-time key at (layer, tree, leaf) signs
// for m under counter: the first 144 bits of Keccak-256(P || ADRSc || m ||
// counter), 4 bits each, most significant first.
func (h *hasher) digits(layer byte, tree uint64, leaf uint32, m *node, counter []byte) (x [chains]byte, sum int) {
	h.setAdrs(layer, tree, adrsEncoding, leaf, 0, 0)
	copy(h.buf[offMsg:], m[:])
	copy(h.buf[offMsg+n:], counter)
	h.keccak(n + counterLen)
	for i := range x {
		x[i] = h.out[i/2] >> (4 * (1 - i%2)) & 0xf
		sum += int(x[i])
	}
	return x, sum
}

// wotsPkFromSig recovers the leaf of a one-time key from its signature of m.
func (h *hasher) wotsPkFromSig(layer byte, tree uint64, leaf uint32, m *node, sig []byte) (node, bool) {
	x, sum := h.digits(layer, tree, leaf, m, sig[:counterLen])
	if sum != targetSum {
		return node{}, false
	}
	var ends [chains * n]byte
	for i := range chains {
		v := node(sig[counterLen+i*n:])
		for j := x[i]; j < chainLength-1; j++ {
			h.setAdrs(layer, tree, adrsChain, leaf, uint32(i), uint32(j))
			v = h.thNode(&v)
		}
		copy(ends[i*n:], v[:])
	}
	h.setAdrs(layer, tree, adrsWotsPk, leaf, 0, 0)
	copy(h.buf[offMsg:], ends[:])
	return h.th(chains * n), true
}
