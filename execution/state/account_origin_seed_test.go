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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// An account's committed origin (AddressPath at originIndex) is the immutable
// pre-block base for the life of the block. calcFees obtains the coinbase via a
// floor-composed reader, so its balance climbs as tips accumulate; if SeedOrigin
// re-published that value it would overwrite the origin every finalized tx,
// corrupting every fall-through read with a mid-block, tip-inflated balance. The
// seed must therefore stick to the first (pre-block) value, mirroring the
// seed-once discipline seedStorageOrigin already applies to storage slots.
func TestAccountOriginSeedsOnce(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0x39, 0x63, 0x43})
	vm := NewVersionMap(nil)

	preBlock := accounts.NewAccount()
	preBlock.Nonce = 7
	preBlock.Balance = *uint256.NewInt(100)

	SeedOrigin(vm, addr, &preBlock, 0)

	// A later finalized tx re-seeds from a floor-composed read carrying accumulated
	// tips — the origin must NOT move.
	midBlock := preBlock
	midBlock.Balance = *uint256.NewInt(150)
	SeedOrigin(vm, addr, &midBlock, 1)

	got, res, ok := vm.ReadAddress(addr, 0)
	require.True(t, ok, "origin must be seeded")
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, originIndex, res.DepIdx(), "account origin must sit at originIndex (-2)")
	require.Equal(t, *uint256.NewInt(100), got.Balance,
		"origin must retain the pre-block balance, not the mid-block re-seed")
	require.Equal(t, uint64(7), got.Nonce)
}

// An account absent at block start has no pre-block record. calcFees reads the coinbase
// after a lower tx credited it, so that read is a mid-block value and must not become
// the origin: the apply loop takes an unchanged account's record from the origin.
func TestAccountOriginSkipsMidBlockFirstSeed(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0x2a, 0xdc})
	vm := NewVersionMap(nil)
	vm.WriteBalance(addr, Version{TxIndex: 0}, *uint256.NewInt(63000), true)

	midBlock := accounts.NewAccount()
	midBlock.Balance = *uint256.NewInt(63000)
	SeedOrigin(vm, addr, &midBlock, 1)

	_, seeded := vm.LoadOriginAccount(addr)
	require.False(t, seeded, "a value read above a lower write is not the block-start record")

	SeedOrigin(vm, addr, &midBlock, 0)
	_, seeded = vm.LoadOriginAccount(addr)
	require.True(t, seeded, "a read with no lower write is the block-start record")
}
