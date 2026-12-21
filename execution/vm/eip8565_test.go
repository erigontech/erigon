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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func runVouchCode(t *testing.T, store byte) (*state.TransactionState, accounts.Address, state.TransientKey) {
	t.Helper()
	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = new(uint64)
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, cfg, Config{})
	acct := accounts.InternAddress(common.Address{19: 0x40})
	// PUSH1 0x07 (value), PUSH1 0x01 (key), <store>, STOP
	code := []byte{byte(PUSH1), 0x07, byte(PUSH1), 0x01, store, byte(STOP)}
	require.NoError(t, ts.SetCode(acct, code, tracing.CodeChangeContractCreation))
	_, _, _, err := evm.Call(accounts.ZeroAddress, acct, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	require.NoError(t, err)
	return ts, acct, state.TransientKey(*uint256.NewInt(1))
}

// EIP-8565: VOUCH writes the dedicated vouch store, isolated from transient storage.
func TestVouchWritesVouchStore(t *testing.T) {
	ts, acct, key := runVouchCode(t, byte(VOUCH))
	require.Equal(t, *uint256.NewInt(7), ts.GetVouch(acct, &key), "VOUCH wrote the vouch store")
	require.Equal(t, uint256.Int{}, ts.GetTransientState(acct, &key), "VOUCH must not touch transient storage")
}

// EIP-8565: TSTORE cannot forge a vouch — only VOUCH writes the vouch store.
func TestTstoreCannotVouch(t *testing.T) {
	ts, acct, key := runVouchCode(t, byte(TSTORE))
	require.Equal(t, uint256.Int{}, ts.GetVouch(acct, &key), "TSTORE must not reach the vouch store")
	require.Equal(t, *uint256.NewInt(7), ts.GetTransientState(acct, &key), "TSTORE wrote transient storage")
}
