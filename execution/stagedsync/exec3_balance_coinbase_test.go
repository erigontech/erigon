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

package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// TestCalcFees_StableCoinbaseSkipsRecord pins calcFees' stableCoinbase rule: on a
// pre-Amsterdam, non-BAL block a live coinbase that already carries a record (a
// non-zero nonce or non-empty code) takes only the BalancePath tip; re-emitting
// its ValuesPath sibling would add a spurious block-access-list entry for a plain
// credit. A first credit (no prior record) still writes the sibling.
//
// TestCalcFees_BALCoinbaseAddressPath covers the same outcome through the vm.HasBAL
// disjunct of skipAddress; this covers the stableCoinbase disjunct with HasBAL off.
func TestCalcFees_StableCoinbaseSkipsRecord(t *testing.T) {
	t.Parallel()
	rules := &chain.Rules{IsSpuriousDragon: true} // pre-Amsterdam
	const tip = 1_000
	for _, tc := range []struct {
		name        string
		pre         *accounts.Account
		wantAddress bool
	}{
		{"live coinbase skips the record", &accounts.Account{Nonce: 5, Balance: *uint256.NewInt(7), CodeHash: accounts.InternCodeHash(common.Hash{0xc0})}, false},
		{"first credit writes the record", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			coinbase := fAddr("coinbase")
			reader := newMapStateReader()
			want := accounts.Account{CodeHash: accounts.EmptyCodeHash}
			if tc.pre != nil {
				reader.accounts[coinbase] = tc.pre
				want = *tc.pre
			}

			result, task := coinbaseTipResult(coinbase, tip)
			result.TxOut = &state.WriteSet{}

			vm := state.NewVersionMap(nil) // HasBAL stays false: stableCoinbase alone drives the skip
			writes, err := result.calcFees(task, vm, reader, rules)
			require.NoError(t, err)

			_, _, wantAddressOk := findAddress(writes, coinbase)
			require.Equal(t, tc.wantAddress, wantAddressOk)

			bw := findBalance(writes, coinbase)
			require.NotNil(t, bw, "the tip credit must emit a BalancePath write")

			vm.FlushWrites(writes, true)
			next := state.NewWithVersionMap(reader, vm)
			next.WithTxContext(1, 2)
			bal, err := next.GetBalance(coinbase)
			require.NoError(t, err)
			require.Equal(t, *new(uint256.Int).AddUint64(&want.Balance, tip), bal, "next tx reads the credited balance")
			nonce, err := next.GetNonce(coinbase)
			require.NoError(t, err)
			require.Equal(t, want.Nonce, nonce, "the coinbase nonce survives the credit")
			codeHash, err := next.GetCodeHash(coinbase)
			require.NoError(t, err)
			require.Equal(t, want.CodeHash, codeHash, "the coinbase code survives the credit")
		})
	}
}
