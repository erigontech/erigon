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

package stages

import (
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/db/kv"
)

// resumesOwnChain reports whether the loaded state is genesis or a checkpoint of the chain this node already holds,
// as opposed to one fetched from elsewhere with nothing persisted behind it.
func resumesOwnChain(tx kv.Tx, loadedSlot uint64) (bool, error) {
	if loadedSlot == 0 {
		return true, nil
	}
	head, _, err := beacon_indicies.ReadCanonicalHead(tx)
	if err != nil {
		return false, err
	}
	return head >= loadedSlot, nil
}
