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

package state

import (
	"fmt"

	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
)

func (w *PBinRangeWriter) CheckRowStampsForTest(leaves []PBinLeaf) func() int {
	want := make(map[string]uint64)
	root := string(pbt.GlobalRootKey())
	for _, leaf := range leaves {
		want[root] = max(want[root], leaf.Stamp)
		for bits := int16(4); bits <= int16(len(leaf.Key)*8); bits += 4 {
			path := eip8297.PathFromBits(leaf.Key, bits)
			key := string(eip8297.EncodeBitPath(&path))
			want[key] = max(want[key], leaf.Stamp)
		}
	}
	lookups := 0
	w.checkStamp = func(key []byte, got uint64) error {
		stamp, ok := want[string(key)]
		if !ok || got != stamp {
			return fmt.Errorf("row %x: stamp %d, reference stamp %d (present %t)", key, got, stamp, ok)
		}
		lookups++
		return nil
	}
	return func() int { return lookups }
}
