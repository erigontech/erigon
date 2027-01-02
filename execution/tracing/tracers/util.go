// Copyright 2023 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package tracers

import (
	"errors"
	"fmt"
	"math"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/vm"
)

const (
	memoryPadLimit = 1024 * 1024
)

// StateAccessOpcodes are the only opcodes the access-list and prestate tracers react to; the rest
// fall through their switch, so the interpreter is told not to deliver them at all.
var StateAccessOpcodes = tracing.NewOpcodeMask(
	byte(vm.SLOAD), byte(vm.SSTORE),
	byte(vm.EXTCODECOPY), byte(vm.EXTCODEHASH), byte(vm.EXTCODESIZE),
	byte(vm.BALANCE), byte(vm.SELFDESTRUCT),
	byte(vm.DELEGATECALL), byte(vm.CALL), byte(vm.STATICCALL), byte(vm.CALLCODE),
	byte(vm.CREATE), byte(vm.CREATE2),
)

// GetMemoryCopyPadded returns a copy of m[offset:offset+size], zero-padded where it extends beyond memory.
func GetMemoryCopyPadded(m []byte, offset, size int64) ([]byte, error) {
	if size == 0 { // the EVM reads no memory for an empty range, whatever its offset
		return nil, nil
	}
	if offset < 0 || size < 0 {
		return nil, errors.New("offset or size must not be negative")
	}
	if size > math.MaxInt64-offset {
		return nil, errors.New("offset and size overflow")
	}
	length := int64(len(m))
	if offset+size < length { // slice fully inside memory
		return memoryCopy(m, offset, size), nil
	}
	paddingNeeded := offset + size - max(length, offset)
	if paddingNeeded > memoryPadLimit {
		return nil, fmt.Errorf("reached limit for padding memory slice: %d", paddingNeeded)
	}
	cpy := make([]byte, size)
	if overlap := length - offset; overlap > 0 {
		copy(cpy, MemoryPtr(m, offset, overlap))
	}
	return cpy, nil
}

func memoryCopy(m []byte, offset, size int64) []byte {
	if size == 0 {
		return nil
	}

	cpy := make([]byte, size)
	copy(cpy, m[offset:offset+size])
	return cpy
}

func MemoryPtr(m []byte, offset, size int64) []byte {
	if size == 0 {
		return nil
	}

	if len(m) > int(offset) {
		return m[offset : offset+size]
	}

	return nil
}

// StackBack returns the n'th item in stack
func StackBack(st []uint256.Int, n int) *uint256.Int {
	return &st[len(st)-n-1]
}
