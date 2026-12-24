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

import "sync/atomic"

// Experimental EIP-8141 SSZ toggles. The EIP keeps RLP on the wire and only
// merkleizes, so no SSZ format is frozen upstream — these default off (the
// RLP/keccak path) and are set once at startup from --experimental.8141.treehash
// and --experimental.8141.ssz. The wire toggle implies the tree-hash toggle, so
// an SSZ-encoded transaction is also hashed over its tree root.
var (
	frameSSZTreeHash atomic.Bool
	frameSSZWire     atomic.Bool
)

// SetFrameSSZTreeHash toggles the SSZ signature-hash / transaction-id path.
func SetFrameSSZTreeHash(on bool) { frameSSZTreeHash.Store(on) }

// SetFrameSSZWire toggles the SSZ wire encoding (and, implicitly, the tree hash).
func SetFrameSSZWire(on bool) { frameSSZWire.Store(on) }

// frameSSZTreeHashEnabled reports whether frame-tx hashing uses the SSZ tree root.
func frameSSZTreeHashEnabled() bool { return frameSSZTreeHash.Load() || frameSSZWire.Load() }

// frameSSZWireEnabled reports whether frame-tx wire encoding uses SSZ.
func frameSSZWireEnabled() bool { return frameSSZWire.Load() }
