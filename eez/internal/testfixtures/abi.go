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

package testfixtures

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
)

// AliasLast returns enc, an ABI encoding, with the one-element array of
// dynamic elements whose offset, relative to base, is at enc[head:] and whose
// tail ends enc turned into n elements, all offsets to the one element.
// Solidity accepts the result; it decodes to n copies.
func AliasLast(enc []byte, base, head, n int) ([]byte, error) {
	if head+32 > len(enc) {
		return nil, errors.New("alias: offset out of range")
	}
	at := base + int(binary.BigEndian.Uint64(enc[head+24:head+32]))
	if at < 0 || at+64 > len(enc) || !bytes.Equal(enc[at:at+64], slices.Concat(word(1), word(32))) {
		return nil, errors.New("alias: not a one-element array of dynamic elements")
	}
	out := slices.Concat(enc[:at], word(n))
	for range n {
		out = append(out, word(32*n)...)
	}
	return append(out, enc[at+64:]...), nil
}

func word(v int) []byte {
	w := make([]byte, 32)
	binary.BigEndian.PutUint64(w[24:], uint64(v))
	return w
}
