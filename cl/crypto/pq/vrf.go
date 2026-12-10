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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64))

package pq

import (
	"fmt"

	leanpq "leanvm.org/go"
)

func VRFVerify(root [32]byte, slot uint64, proof []byte) error {
	if len(proof) != VRFProofSize {
		return fmt.Errorf("pq: VRF proof length is %d, want %d", len(proof), VRFProofSize)
	}
	var nativeProof leanpq.VrfProof
	copy(nativeProof[:], proof)
	return leanpq.VrfVerify(root, slot, nativeProof)
}
