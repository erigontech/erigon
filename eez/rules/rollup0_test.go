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

package rules

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func rollup0Native(t *testing.T, selector [4]byte, gas uint64) types.Transaction {
	t.Helper()
	tx, err := systemtx.NewNative(protocol.NativeTx{ChainID: 6290, GasLimit: gas, To: protocol.EEZL2Address, Input: append(selector[:], 1)})
	require.NoError(t, err)
	return tx
}

// TestRollup0NativeRules checks the rules of type 0x45 under rollup0: gas
// bound by the block, a load followed by its user transaction, deliveries
// and loads only, no history update, no type 0x76, and no protocol-balance
// burn after a group or at the end of the block.
func TestRollup0NativeRules(t *testing.T) {
	cfg, ibs, header := block1(t, networks.Devnet)
	e, err := New(cfg)
	require.NoError(t, err)

	tx := rollup0Native(t, delivery, protocol.NativeTxGasCap)
	bound, err := e.BindTxGas(tx, 1_000_000)
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_000), bound.GetGasLimit())

	user := &types.DynamicFeeTransaction{}
	legacy, err := systemtx.New(protocol.SystemTx{ChainID: 6290, To: protocol.EEZL2Address})
	require.NoError(t, err)
	gas := protocol.NativeTxGasCap
	for _, tc := range []struct {
		name  string
		txs   types.Transactions
		valid bool
	}{
		{"outbound pair and delivery", types.Transactions{rollup0Native(t, load, gas), user, rollup0Native(t, delivery, gas), user}, true},
		{"load last", types.Transactions{rollup0Native(t, load, gas)}, false},
		{"load then delivery", types.Transactions{rollup0Native(t, load, gas), rollup0Native(t, delivery, gas)}, false},
		{"other selector", types.Transactions{rollup0Native(t, [4]byte{1, 2, 3, 4}, gas)}, false},
		{"history update", types.Transactions{historyUpdate(t)}, false},
		{"type 0x76", types.Transactions{legacy}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := e.validateSystemTxs(header, nil, tc.txs)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}

	eezl2, system := accounts.InternAddress(protocol.EEZL2Address), accounts.InternAddress(protocol.NativeSystemAddress)
	fund(t, ibs, 5, eezl2, system)
	require.NoError(t, e.PostProcessTx(cfg, ibs, types.Transactions{rollup0Native(t, delivery, gas)}, 0))
	require.NoError(t, e.finalize(ibs, nil))
	requireBalance(t, ibs, 5, eezl2, system)
}
