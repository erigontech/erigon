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
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"

	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/rlp"
)

// CheckBlockAccessListBytes returns an error if DecodeBlockAccessListSidecarForBlock or ValidateForBlock reject data
// for a reason other than ErrBlockAccessListTooLarge, and the number of items the gas limit bounds. It allocates
// nothing, so it can check a list that is too large to decode.
func CheckBlockAccessListBytes(data []byte, txCount int) (items uint64, err error) {
	top := rlpReader{rest: data}
	list := top.list()
	if top.err != nil {
		return 0, top.err
	}
	if len(top.rest) != 0 {
		return 0, errors.New("trailing bytes after block access list")
	}
	maxIndex := uint64(txCount) + 1
	var prevAddress []byte
	for list.more() {
		items++
		account := list.list()
		address := account.fixed(length.Addr)
		if account.err == nil && prevAddress != nil && bytes.Compare(prevAddress, address) >= 0 {
			return 0, fmt.Errorf("%w: account addresses must be strictly increasing", ErrInvalidBlockAccessList)
		}
		prevAddress = address

		slots := account.list()
		slotsBody := slots.rest
		var prevSlot []byte
		for slots.more() {
			items++
			slot := slots.list()
			key := slot.uint(length.Hash)
			if slot.err == nil && prevSlot != nil && compareRLPInts(prevSlot, key) >= 0 {
				return 0, fmt.Errorf("%w: slots must be strictly increasing", ErrInvalidBlockAccessList)
			}
			prevSlot = key
			changes := slot.list()
			if changes.err == nil && len(changes.rest) == 0 {
				return 0, fmt.Errorf("%w: empty slot changes", ErrInvalidBlockAccessList)
			}
			if err := checkBlockAccessChanges(&changes, maxIndex, uint256Change); err != nil {
				return 0, err
			}
			slot.end(&changes)
			slots.end(&slot)
		}
		account.end(&slots)

		reads := account.list()
		readsBody := reads.rest
		var prevRead []byte
		for reads.more() {
			items++
			key := reads.uint(length.Hash)
			if reads.err == nil && prevRead != nil && compareRLPInts(prevRead, key) >= 0 {
				return 0, fmt.Errorf("%w: storage reads must be strictly increasing", ErrInvalidBlockAccessList)
			}
			prevRead = key
		}
		account.end(&reads)
		if account.err == nil && slotsAndReadsOverlap(slotsBody, readsBody) {
			return 0, fmt.Errorf("%w: storage key in both changes and reads", ErrInvalidBlockAccessList)
		}

		for _, value := range [...]changeValue{uint256Change, uint64Change, codeChange} {
			changes := account.list()
			if err := checkBlockAccessChanges(&changes, maxIndex, value); err != nil {
				return 0, err
			}
			account.end(&changes)
		}
		list.end(&account)
	}
	top.end(&list)
	return items, top.err
}

type changeValue uint8

const (
	uint256Change changeValue = iota
	uint64Change
	codeChange
)

// checkBlockAccessChanges checks a list of [index, value...] changes with strictly increasing indices.
func checkBlockAccessChanges(r *rlpReader, maxIndex uint64, value changeValue) error {
	var lastIndex uint64
	for first := true; r.more(); first = false {
		change := r.list()
		index := change.uint64()
		switch value {
		case uint256Change:
			change.uint(32)
		case uint64Change:
			change.uint(8)
		case codeChange:
			checkCodeChange(&change)
		}
		r.end(&change)
		if r.err != nil {
			return r.err
		}
		switch {
		case index > math.MaxUint32:
			return fmt.Errorf("read Index: value %d exceeds uint32", index)
		case index > maxIndex:
			return fmt.Errorf("%w: block access index %d exceeds len(transactions)+1 = %d", ErrInvalidBlockAccessList, index, maxIndex)
		case !first && index <= lastIndex:
			return fmt.Errorf("%w: indices must be strictly increasing", ErrInvalidBlockAccessList)
		}
		lastIndex = index
	}
	return r.err
}

// checkCodeChange checks the bytecode and optional code hash of a CodeChange.
func checkCodeChange(r *rlpReader) {
	bytecode := r.bytes()
	if !r.more() {
		return
	}
	hash := r.fixed(length.Hash)
	switch {
	case r.err != nil:
	case len(bytecode) != 0:
		r.err = fmt.Errorf("%w: adopted code change contains bytecode", ErrInvalidBlockAccessList)
	case bytes.Equal(hash, empty.CodeHash[:]):
		r.err = fmt.Errorf("%w: cannot adopt the empty code hash", ErrInvalidBlockAccessList)
	}
}

// compareRLPInts compares the contents of two canonical RLP integers.
func compareRLPInts(a, b []byte) int {
	if c := cmp.Compare(len(a), len(b)); c != 0 {
		return c
	}
	return bytes.Compare(a, b)
}

// slotsAndReadsOverlap merges the slot changes and storage reads of an account, both already checked and sorted.
func slotsAndReadsOverlap(slots, reads []byte) bool {
	for len(slots) > 0 && len(reads) > 0 {
		slot, slotsRest, _ := rlp.SplitList(slots)
		_, slotKey, _, _ := rlp.Split(slot)
		_, readKey, readsRest, _ := rlp.Split(reads)
		switch compareRLPInts(slotKey, readKey) {
		case 0:
			return true
		case -1:
			slots = slotsRest
		default:
			reads = readsRest
		}
	}
	return false
}
