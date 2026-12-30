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

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// emptyAccountReader serves one existing, already-empty account.
type emptyAccountReader struct {
	NoopReader
	addr accounts.Address
	acc  *accounts.Account
}

func (r *emptyAccountReader) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	if address == r.addr {
		return r.acc, nil
	}
	return nil, nil
}

func (r *emptyAccountReader) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return r.ReadAccountData(address)
}

// touchThenRevertRemoves touches an already-empty account on the versioned
// (parallel) path, reverts the transaction, and reports whether the finalized
// write set removes the account (the balance-deleted removal verdict). RIPEMD's
// touch bumps its journal dirty count so the touch outlives the revert (an ordinary
// account's reverted touch leaves no write), and FinalizedWrites emits the EIP-161 removal.
func touchThenRevertRemoves(t *testing.T, addr accounts.Address) bool {
	t.Helper()

	empty := accounts.NewAccount() // balance 0, nonce 0, empty code hash
	reader := &emptyAccountReader{addr: addr, acc: &empty}

	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 0)
	ts.SetVersion(0)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, uint256.Int{}, 0))
	ts.RevertToSnapshot(snap, nil)

	writes := finalizedWrites(t, ts, &chain.Rules{IsSpuriousDragon: true})
	bal, ok := writes.GetBalance(addr)
	return ok && bal.Deletes()
}

// TestEIP161RipemdTouchSurvivesRevertOnVersionedPath pins RIPEMD-160's special
// case on the parallel state path.
//
// touchAccount deliberately bumps ripemd's journal dirty count so a touch
// outlives the reverting transaction, and serial therefore still sweeps the
// account under EIP-161. The versioned path derives its write set from
// writes, and reverting the touch's zero-balance write dropped that
// sweep — so the account kept its trie leaf and mainnet's Spurious Dragon
// clearing blocks re-executed to a wrong state root (first observed at block
// 2,675,119).
//
// An ordinary account is the control: its reverted touch must NOT sweep, which
// is what makes ripemd's exemption specific rather than a blanket rule.
func TestEIP161RipemdTouchSurvivesRevertOnVersionedPath(t *testing.T) {
	t.Parallel()

	t.Run("ripemd is swept despite the revert", func(t *testing.T) {
		t.Parallel()
		require.True(t, touchThenRevertRemoves(t, accounts.InternAddress(ripemd.Value())),
			"ripemd's touch outlives a revert, so EIP-161 must still remove it")
	})

	t.Run("ordinary account is not swept", func(t *testing.T) {
		t.Parallel()
		require.False(t, touchThenRevertRemoves(t, toAddr([]byte("ordinary-empty"))),
			"a reverted touch must not remove an ordinary empty account")
	})
}

// TestRevertResetsRipemdEmptinessSoReTouchIsRecorded pins the journal-revert reset of the
// ripemd emptiness memo. A credit makes ripemd non-empty and memoizes that; reverting the credit
// restores the empty account but does not pass through recordWriteBalance, so without dropping the
// memo a later touch reads the stale "not empty" verdict, skips the touch, and the empty account
// is never swept under EIP-161.
func TestRevertResetsRipemdEmptinessSoReTouchIsRecorded(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(ripemd.Value())
	empty := accounts.NewAccount()
	reader := &emptyAccountReader{addr: addr, acc: &empty}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	defer ts.Close()
	ts.WithTxContext(1, 0)
	ts.SetVersion(0)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(100), 0))
	require.NoError(t, ts.TouchAccount(addr))
	require.Equal(t, int8(ripemdEmptinessNotEmpty), ts.ripemdEmptiness, "the credited account memoizes as not-empty")

	ts.RevertToSnapshot(snap, nil)
	require.NoError(t, ts.TouchAccount(addr))

	writes := finalizedWrites(t, ts, &chain.Rules{IsSpuriousDragon: true})
	bal, ok := writes.GetBalance(addr)
	require.True(t, ok && bal.Deletes(),
		"the re-touch after the revert must sweep the now-empty ripemd account")
}

// TestWithTxContextResetsRipemdEmptiness pins that reusing one state across transactions
// (BlockGen / SimulatedBackend drive many txs through a single TransactionState via
// WithTxContext, without a full Reset) drops the per-tx ripemd emptiness memo, so a later
// transaction re-evaluates ripemd instead of acting on the previous transaction's stale verdict.
func TestWithTxContextResetsRipemdEmptiness(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(ripemd.Value())
	empty := accounts.NewAccount()
	reader := &emptyAccountReader{addr: addr, acc: &empty}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	defer ts.Close()

	ts.WithTxContext(1, 0)
	ts.SetVersion(0)
	require.NoError(t, ts.TouchAccount(addr))
	require.NotEqual(t, int8(ripemdEmptinessUnknown), ts.ripemdEmptiness, "the touch memoizes ripemd's emptiness")

	ts.WithTxContext(2, 0)
	require.Equal(t, int8(ripemdEmptinessUnknown), ts.ripemdEmptiness, "a new tx context drops the stale ripemd memo")
}
