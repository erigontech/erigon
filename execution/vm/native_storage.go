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

package vm

import (
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// Protocol code that touches storage without executing SLOAD or SSTORE uses
// nativeStorageRead and nativeStorageWrite, so that tracers see the access.
// The caller charges for the access first.

func (evm *EVM) nativeStorageRead(account accounts.Address, slot accounts.StorageKey) (uint256.Int, error) {
	evm.traceStorageRead(account, slot)
	return evm.intraBlockState.GetState(account, slot)
}

func (evm *EVM) nativeStorageWrite(account accounts.Address, slot accounts.StorageKey, value uint256.Int) error {
	evm.traceStorageRead(account, slot)
	return evm.intraBlockState.SetState(account, slot, value)
}

func (evm *EVM) traceStorageRead(account accounts.Address, slot accounts.StorageKey) {
	if tracer := evm.config.Tracer; tracer != nil && tracer.OnStorageRead != nil {
		tracer.OnStorageRead(account, slot)
	}
}
