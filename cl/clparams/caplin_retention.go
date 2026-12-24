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

package clparams

type CaplinFloor struct {
	AtSlot bool
	Slot   uint64
}

type CaplinRetention struct {
	Blocks, Sidecars, States CaplinFloor
}

func CaplinRetentionFromFlags(blocksArchive, statesArchive, blobsArchive bool, blobsFromSlot uint64) CaplinRetention {
	r := CaplinRetention{
		Blocks: CaplinFloor{AtSlot: blocksArchive || statesArchive || blobsArchive},
		States: CaplinFloor{AtSlot: statesArchive},
	}
	if blobsArchive {
		r.Sidecars = CaplinFloor{AtSlot: true, Slot: blobsFromSlot}
	}
	return r
}
