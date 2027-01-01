// Copyright 2024 The Erigon Authors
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

package snaptype

import (
	"slices"

	"github.com/erigontech/erigon/db/version"
)

var (
	BeaconBlocks = SnapType{
		enum:     CaplinEnums.BeaconBlocks,
		name:     "beaconblocks",
		versions: version.V1_1_standart,
		indexes:  []Index{CaplinIndexes.BeaconBlockSlot},
	}
	BlobSidecars = SnapType{
		enum:     CaplinEnums.BlobSidecars,
		name:     "blobsidecars",
		versions: version.V1_1_standart,
		indexes:  []Index{CaplinIndexes.BlobSidecarSlot},
	}

	CaplinSnapshotTypes = []Type{BeaconBlocks, BlobSidecars}
)

func init() {
	for _, typ := range CaplinSnapshotTypes {
		RegisterCaplinType(typ.Enum(), typ.Name(), typ.Versions(), nil, typ.Indexes(), nil)
	}
	for _, typ := range CaplinStateSnapshotTypes {
		RegisterCaplinType(typ.Enum(), typ.Name(), typ.Versions(), nil, typ.Indexes(), nil)
	}
}

func IsCaplinType(t Enum) bool {
	return t >= MinCaplinEnum && t < MaxCaplinEnum
}

func IsCaplinState(t Enum) bool {
	return t >= MinCaplinStateEnum && t < MaxCaplinEnum
}

func IsCaplinBlockOrBlobFile(name string) bool {
	return isFileOfType(name, BeaconBlocks.Enum(), BlobSidecars.Enum())
}

func isFileOfType(name string, types ...Enum) bool {
	info, _, ok := ParseFileName("", name)
	return ok && info.Type != nil && slices.Contains(types, info.Type.Enum())
}
