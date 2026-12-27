// Copyright 2022 The go-ethereum Authors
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

package state

import (
	"math/bits"
	"unsafe"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/maphash"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// TransientKey is an EIP-1153 slot key. It stays a raw word, not an interned StorageKey:
// transient slots never leave the transaction.
type TransientKey uint256.Int

// transientStorage is a representation of EIP-1153 "Transient Storage".
type transientStorage map[accounts.Address]*transientSlots

// transientScanLimit is how many slots are scanned before an index is built: Go
// hashes a 32-byte map key even in a one-group map, and the scan is cheaper.
const transientScanLimit = 32

// transientSlots only appends, so a slot index stays valid for the journal until
// the transaction ends.
type transientSlots struct {
	values    []uint256.Int
	journaled []uint64       // journal.slotEpoch of each slot's latest entry
	keys      []TransientKey // the key of each slot
	// index is an open-addressing table of slot+1 (0 is empty), at most half full.
	// nil until len(keys) > transientScanLimit.
	index []uint32

	// addEntry is 1 + the journal index of the entry for the latest slots added, 0 for none.
	// New slots join it while journal.epoch is still addEpoch and no open snapshot is newer.
	addEntry int
	addEpoch uint64
}

// newTransientStorage creates a new instance of a transientStorage.
func newTransientStorage() transientStorage {
	return make(transientStorage)
}

// Set sets the transient-storage `value` for `key` at the given `addr` and journals the previous value.
// snapshot is the journal index of the newest open snapshot.
func (t transientStorage) Set(j *journal, snapshot int, addr accounts.Address, key *TransientKey, value *uint256.Int) {
	s, i := t.find(addr, key)
	if i < 0 {
		if value.IsZero() {
			return
		}
		s, i = t.add(addr, key)
		if s.addEntry > snapshot && s.addEpoch == j.epoch {
			j.entries[s.addEntry-1].value[0] = uint64(i + 1)
		} else {
			j.transientSlotsAdded(addr, i)
			s.addEntry, s.addEpoch = len(j.entries), j.epoch
		}
		s.journaled[i] = j.slotEpoch
	}
	if prev := s.values[i]; prev != *value {
		if s.journaled[i] != j.slotEpoch {
			j.transientStorageChange(addr, i, prev)
			s.journaled[i] = j.slotEpoch
		}
		s.values[i] = *value
	}
}

// restore writes back a value that Set journalled for the slot index. It skips slots
// that Prepare's clear dropped: a revert crosses it when transactions share one snapshot.
func (t transientStorage) restore(addr accounts.Address, slot int, value uint256.Int) {
	if s := t[addr]; s != nil && slot < len(s.values) {
		s.values[slot] = value
	}
}

// clearRange zeroes the slots [from, to), which a revert treats as never added.
func (t transientStorage) clearRange(addr accounts.Address, from, to int) {
	if s := t[addr]; s != nil && from < len(s.values) {
		clear(s.values[from:min(to, len(s.values))])
	}
}

// Get gets the transient storage for `key` at the given `addr`.
func (t transientStorage) Get(addr accounts.Address, key *TransientKey) uint256.Int {
	if len(t) == 0 {
		return uint256.Int{}
	}
	if s := t[addr]; s != nil {
		if i := s.find(key); i >= 0 {
			return s.values[i]
		}
	}
	return uint256.Int{}
}

func (t transientStorage) find(addr accounts.Address, key *TransientKey) (*transientSlots, int) {
	s := t[addr]
	if s == nil {
		return nil, -1
	}
	i := s.find(key)
	return s, i
}

func (t transientStorage) add(addr accounts.Address, key *TransientKey) (*transientSlots, int) {
	s := t[addr]
	if s == nil {
		s = &transientSlots{}
		t[addr] = s
	}
	i := s.add(key)
	return s, i
}

func (s *transientSlots) find(key *TransientKey) int {
	if s.index == nil {
		for i := range s.keys {
			if s.keys[i] == *key {
				return i
			}
		}
		return -1
	}
	mask := uint64(len(s.index) - 1)
	for h := transientHash(key); ; h++ {
		v := s.index[h&mask]
		if v == 0 {
			return -1
		}
		if s.keys[v-1] == *key {
			return int(v - 1)
		}
	}
}

func (s *transientSlots) add(key *TransientKey) int {
	i := len(s.values)
	s.values = append(s.values, uint256.Int{})
	s.journaled = append(s.journaled, 0)
	s.keys = append(s.keys, *key)
	switch {
	case s.index != nil && 2*len(s.keys) <= len(s.index):
		s.insert(i)
	case len(s.keys) > transientScanLimit:
		s.index = make([]uint32, 1<<bits.Len(uint(2*len(s.keys))))
		for j := range s.keys {
			s.insert(j)
		}
	}
	return i
}

func (s *transientSlots) insert(slot int) {
	mask := uint64(len(s.index) - 1)
	h := transientHash(&s.keys[slot])
	for s.index[h&mask] != 0 {
		h++
	}
	s.index[h&mask] = uint32(slot + 1)
}

func transientHash(key *TransientKey) uint64 {
	return maphash.Hash(unsafe.Slice((*byte)(unsafe.Pointer(key)), unsafe.Sizeof(*key)))
}
