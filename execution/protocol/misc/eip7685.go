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

package misc

import (
	"fmt"
	"slices"

	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func dequeueRequests(
	syscall rules.SystemCall, state *state.TransactionState, addr accounts.Address,
	requestType byte, eip int, addressLabel string,
) (*types.FlatRequest, error) {
	codeSize, err := state.GetCodeSize(addr)
	if err != nil {
		return nil, err
	}
	if codeSize == 0 {
		return nil, fmt.Errorf("[EIP-%d] Syscall failure: Empty Code at %s%x", eip, addressLabel, addr)
	}

	data, err := syscall(addr, nil)
	if err != nil {
		return nil, fmt.Errorf("[EIP-%d] Unprecedented Syscall failure: %s%x error=%s", eip, addressLabel, addr, err.Error())
	}
	if len(data) == 0 {
		return nil, nil
	}
	return &types.FlatRequest{Type: requestType, RequestData: slices.Clone(data)}, nil
}
