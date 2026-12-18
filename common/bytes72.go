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

package common

import (
	"reflect"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
)

var bytes72T = reflect.TypeFor[Bytes72]()

type Bytes72 [length.Bytes72]byte

// Hex converts the value to a hex string.
func (b Bytes72) Hex() string { return hexutil.Encode(b[:]) }

// String implements the stringer interface.
func (b Bytes72) String() string { return b.Hex() }

// UnmarshalJSON parses the value in hex syntax.
func (b *Bytes72) UnmarshalJSON(input []byte) error {
	return hexutil.UnmarshalFixedJSON(bytes72T, input, b[:])
}

// UnmarshalText parses the value in hex syntax.
func (b *Bytes72) UnmarshalText(input []byte) error {
	return hexutil.UnmarshalFixedText("Bytes72", input, b[:])
}

// MarshalText returns the hex representation of b.
func (b Bytes72) MarshalText() ([]byte, error) { return hexutil.Bytes(b[:]).MarshalText() }

// AppendText implements encoding.TextAppender (alloc-free MarshalText).
func (b Bytes72) AppendText(dst []byte) ([]byte, error) { return hexutil.Bytes(b[:]).AppendText(dst) }
