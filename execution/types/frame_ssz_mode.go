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

// From devnet-2 the EIP-8141 tree hash (SSZ signature-hash / transaction-id, the
// 70+data calldata floor and the lower intrinsic) is the default; devnet-1's
// experimental --experimental.8141.treehash flag is gone. setFrameSSZTreeHash only
// remains so tests can still exercise the legacy RLP hash path.
//
// The SSZ wire encoding stays an opt-in toggle (--experimental.8141.ssz): no SSZ
// wire format is frozen upstream, so it defaults off (the RLP wire path).
var (
	frameSSZTreeHash atomic.Bool
	frameSSZWire     atomic.Bool
)

func init() { frameSSZTreeHash.Store(true) }

// setFrameSSZTreeHash toggles the SSZ tree-hash path. Test-only: production keeps
// the devnet-2 default (on).
func setFrameSSZTreeHash(on bool) { frameSSZTreeHash.Store(on) }

// SetFrameSSZWire toggles the SSZ wire encoding.
func SetFrameSSZWire(on bool) { frameSSZWire.Store(on) }

// frameSSZTreeHashEnabled reports whether frame-tx hashing uses the SSZ tree root.
func frameSSZTreeHashEnabled() bool { return frameSSZTreeHash.Load() || frameSSZWire.Load() }

// frameSSZWireEnabled reports whether frame-tx wire encoding uses SSZ.
func frameSSZWireEnabled() bool { return frameSSZWire.Load() }
