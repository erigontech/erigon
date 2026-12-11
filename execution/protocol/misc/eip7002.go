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

package misc

import (
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// See https://github.com/ethereum/EIPs/blob/master/EIPS/eip-7002.md#system-call
func DequeueWithdrawalRequests7002(syscall rules.SystemCall, state *state.TransactionState, withdrawalRequestAddress accounts.Address) (*types.FlatRequest, error) {
	return dequeueRequests(syscall, state, withdrawalRequestAddress, types.WithdrawalRequestType, 7002, "WithdrawalRequestAddress=")
}
