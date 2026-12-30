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

package bal

import (
	"iter"
	"slices"

	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type indexedChange interface{ GetIndex() uint32 }

func finalChangeUpTo[T indexedChange](changes []T, maxTxIndex uint32) (T, bool) {
	for _, change := range slices.Backward(changes) {
		if change.GetIndex() <= maxTxIndex {
			return change, true
		}
	}
	var zero T
	return zero, false
}

func changedIn[T indexedChange](changes []T, after int64, end uint32) bool {
	change, ok := finalChangeUpTo(changes, end)
	return ok && int64(change.GetIndex()) > after
}

// Changed reports whether the latest change at or before maxTxIndex is after afterTxIndex.
func Changed[T indexedChange](changes []T, afterTxIndex int64, maxTxIndex uint32) bool {
	return changedIn(changes, afterTxIndex, maxTxIndex)
}

func ChangedKeysAfter(list types.BlockAccessList, after int64, end uint32) iter.Seq2[accounts.Address, *accounts.StorageKey] {
	return func(yield func(accounts.Address, *accounts.StorageKey) bool) {
		for i := range list {
			ac := &list[i]
			addr := accounts.InternAddress(ac.Address)
			touched := changedIn(ac.BalanceChanges, after, end) || changedIn(ac.NonceChanges, after, end) || changedIn(ac.CodeChanges, after, end)
			if touched && !yield(addr, nil) {
				return
			}
			for j := range ac.StorageChanges {
				slot := &ac.StorageChanges[j]
				if !changedIn(slot.Changes, after, end) {
					continue
				}
				if !touched && !yield(addr, nil) {
					return
				}
				if !yield(addr, &slot.Slot) {
					return
				}
				touched = true
			}
		}
	}
}
