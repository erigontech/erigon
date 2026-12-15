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

package systemtx

import (
	"bytes"

	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// IsSystem reports whether tx is of an EEZ system type: 0x76, 0x45 or 0x46.
func IsSystem(tx types.Transaction) bool {
	switch tx.Type() {
	case protocol.SystemTxType, protocol.NativeTxType, protocol.HistoryTxType:
		return true
	}
	return false
}

// IsSystemSender reports whether addr sends EEZ system transactions: the
// system address of type 0x76, or the native one of types 0x45 and 0x46.
// No user shares either.
func IsSystemSender(addr accounts.Address) bool {
	return addr == systemAddress || addr == nativeSystemAddress
}

// Loads reports whether tx is a system transaction loading an execution
// table, the start of an outbound group.
func Loads(tx types.Transaction) bool {
	return IsSystem(tx) && bytes.HasPrefix(tx.GetData(), protocol.LoadExecutionTableSelector[:])
}

// Delivers reports whether tx is a system transaction delivering an
// incoming call, a group of its own.
func Delivers(tx types.Transaction) bool {
	return IsSystem(tx) && bytes.HasPrefix(tx.GetData(), protocol.ExecuteIncomingCrossChainCallSelector[:])
}

// EndsGroup reports whether txs[i] ends a cross-chain group: a delivery, or
// the user transaction after a load. Other ordinary transactions end none.
func EndsGroup(txs types.Transactions, i int) bool {
	return Delivers(txs[i]) || !IsSystem(txs[i]) && i > 0 && Loads(txs[i-1])
}

// GroupEnds returns the lengths of the prefixes of txs, a Sync block's, that
// end a cross-chain group (EndsGroup).
func GroupEnds(txs types.Transactions) []int {
	var ends []int
	for i := range txs {
		if EndsGroup(txs, i) {
			ends = append(ends, i+1)
		}
	}
	return ends
}
